//go:build duckdb_arrow

package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fairtier/duckflight/internal/config"
)

const spillSQL = `SELECT count(*), max(m) FROM (
	SELECT m, row_number() OVER (ORDER BY m) AS n
	FROM (SELECT md5(range::VARCHAR) AS m FROM range(3000000))) WHERE n > 0`

// spillThenReplace makes the engine spill to its temp_directory and then
// replaces every pooled connection, the way ended client sessions do.
func spillThenReplace(t *testing.T, eng *Engine, spillDir string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	ac, err := eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	rdr, err := ac.Arrow.QueryContext(ctx, spillSQL)
	if err != nil {
		t.Fatalf("spilling query: %v", err)
	}
	for rdr.Next() {
	}
	if err := rdr.Err(); err != nil {
		t.Fatalf("spilling query: %v", err)
	}
	rdr.Release()

	// Without a spill this test would prove nothing. DuckDB creates the
	// directory when it first writes to it.
	if _, err := os.Stat(spillDir); err != nil {
		t.Fatalf("query did not spill: %v", err)
	}
	eng.Pool.Discard(ac)

	for range 2 * eng.Pool.Cap() {
		ac, err := eng.Pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire after replacement: %v", err)
		}
		eng.Pool.Discard(ac)
	}
	if got, want := eng.Pool.Len(), eng.Pool.Cap(); got != want {
		t.Fatalf("pool has %d of %d connections after replacing them", got, want)
	}
}

// Regression test: DuckDB refuses SET temp_directory once anything has
// spilled, and boot SQL used to run it on every connection. Each session that
// ended after the first spill then took its connection out of the pool, until
// every query hung.
func TestReplaceConnectionAfterSpill(t *testing.T) {
	cfg := &config.Config{MemoryLimit: "64MB", MaxThreads: 2, PoolSize: 2, TempDirectory: filepath.Join(t.TempDir(), "spill")}
	eng, err := NewEngine(cfg)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer func() { _ = eng.Close() }()
	spillThenReplace(t, eng, cfg.TempDirectory)

	// Reconcile SQL (rotated secrets) opens its own connection.
	if err := eng.ExecSQL(context.Background(), "after spill", "SELECT 1"); err != nil {
		t.Fatalf("ExecSQL after spill: %v", err)
	}
}

func TestReplaceReadOnlyConnectionAfterSpill(t *testing.T) {
	cfg := &config.Config{
		MemoryLimit: "1GB", MaxThreads: 2, PoolSize: 2, TempDirectory: t.TempDir(),
		ReadOnly: &config.ReadOnlyConfig{MemoryLimit: "64MB"},
	}
	eng, err := NewReadOnlyEngine(cfg)
	if err != nil {
		t.Fatalf("NewReadOnlyEngine: %v", err)
	}
	defer func() { _ = eng.Close() }()
	spillThenReplace(t, eng, filepath.Join(cfg.TempDirectory, "read-only"))
}

// The boot statements that do run again must be accepted while queries are
// spilling and the buffer pool is full, not only on an idle instance.
func TestReplaceConnectionsUnderLoad(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cfg := &config.Config{MemoryLimit: "64MB", MaxThreads: 2, PoolSize: 3, TempDirectory: filepath.Join(t.TempDir(), "spill")}
	eng, err := NewEngine(cfg)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer func() { _ = eng.Close() }()

	busy, err := eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		for range 3 {
			if _, err := busy.ExecContext(ctx, spillSQL); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()

	for n := 0; ; n++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("query on another connection: %v", err)
			}
			if n == 0 {
				t.Fatal("no connection was replaced while the query ran")
			}
			eng.Pool.Release(busy)
			return
		default:
		}
		ac, err := eng.Pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		conn, err := eng.Pool.newConn()
		if err != nil {
			t.Fatalf("boot SQL refused under load: %v", err)
		}
		_ = conn.conn.Close()
		eng.Pool.Discard(ac)
	}
}

// Repeating the instance-wide SETs is what undoes a client's. Only an
// unrestricted instance lets a client SET anything.
func TestReplacementRestoresInstanceSettings(t *testing.T) {
	ctx := context.Background()
	eng, err := NewEngine(&config.Config{MemoryLimit: "256MiB", MaxThreads: 2, PoolSize: 1, Unrestricted: true})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer func() { _ = eng.Close() }()

	ac, err := eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if _, err := ac.ExecContext(ctx, "SET memory_limit = '64MiB'; SET threads = 1"); err != nil {
		t.Fatalf("SET: %v", err)
	}
	eng.Pool.Discard(ac)

	ac, err = eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer eng.Pool.Release(ac)
	got, err := queryOne(ctx, ac, "SELECT current_setting('memory_limit') || ' ' || current_setting('threads')")
	if err != nil || got != "256.0 MiB 2" {
		t.Fatalf("settings after replacement = %q, %v; want the configured ones", got, err)
	}
}

// breakNewConn makes opening connections fail until the returned function is
// called, and shortens the pool's waits.
func breakNewConn(p *ArrowPool) (attempts *atomic.Int32, repair func()) {
	var broken atomic.Bool
	broken.Store(true)
	attempts = new(atomic.Int32)
	open := p.newConn
	p.newConn = func() (*ArrowConn, error) {
		attempts.Add(1)
		if broken.Load() {
			return nil, errors.New("boot SQL failed at internal-endpoint")
		}
		return open()
	}
	p.retryMin, p.retryMax, p.missingWait = time.Millisecond, 5*time.Millisecond, 50*time.Millisecond
	return attempts, func() { broken.Store(false) }
}

// Whatever the reason a replacement fails, the pool gets its slot back once
// the reason is gone, and queries meanwhile get an error instead of hanging.
func TestFailedReplacementIsRetried(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	eng, err := NewEngine(&config.Config{MemoryLimit: "64MB", MaxThreads: 1, PoolSize: 2})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer func() { _ = eng.Close() }()
	attempts, repair := breakNewConn(eng.Pool)

	for range 2 {
		ac, err := eng.Pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		eng.Pool.Discard(ac)
	}
	if got := eng.Pool.Missing(); got != 2 {
		t.Fatalf("Missing() = %d, want 2", got)
	}

	_, err = eng.Pool.Acquire(ctx)
	if !errors.Is(err, ErrConnectionsMissing) {
		t.Fatalf("Acquire with no connection left = %v, want ErrConnectionsMissing", err)
	}
	if strings.Contains(err.Error(), "internal-endpoint") {
		t.Fatalf("client error carries the cause: %v", err)
	}
	if attempts.Load() < 4 {
		t.Fatalf("only %d attempts; a failed replacement is not retried", attempts.Load())
	}

	repair()
	for range 2 {
		if _, err := eng.Pool.Acquire(ctx); err != nil {
			t.Fatalf("Acquire after the cause is gone: %v", err)
		}
	}
	for eng.Pool.Missing() != 0 {
		if ctx.Err() != nil {
			t.Fatalf("Missing() = %d after both slots came back", eng.Pool.Missing())
		}
		time.Sleep(time.Millisecond)
	}
}

// A pool that is merely busy keeps its queries waiting, however long.
func TestAcquireWaitsForBusyPool(t *testing.T) {
	eng, err := NewEngine(&config.Config{MemoryLimit: "64MB", MaxThreads: 1, PoolSize: 1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer func() { _ = eng.Close() }()
	eng.Pool.missingWait = time.Millisecond

	ac, err := eng.Pool.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	time.AfterFunc(100*time.Millisecond, func() { eng.Pool.Release(ac) })
	if _, err := eng.Pool.Acquire(context.Background()); err != nil {
		t.Fatalf("Acquire on a busy pool: %v", err)
	}
}

func TestCloseStopsRetries(t *testing.T) {
	eng, err := NewEngine(&config.Config{MemoryLimit: "64MB", MaxThreads: 1, PoolSize: 1})
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	attempts, _ := breakNewConn(eng.Pool)
	ac, err := eng.Pool.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	eng.Pool.Discard(ac)
	_ = eng.Close()
	time.Sleep(20 * time.Millisecond) // an attempt already running may finish
	before := attempts.Load()
	time.Sleep(50 * time.Millisecond)
	if after := attempts.Load(); after != before {
		t.Fatalf("%d more attempts after Close", after-before)
	}
}
