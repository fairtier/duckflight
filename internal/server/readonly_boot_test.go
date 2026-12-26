//go:build duckdb_arrow

package server

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/engine"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func readOnlyBootConfig() *config.Config {
	return &config.Config{
		MemoryLimit: "128MB", MaxThreads: 1, PoolSize: 1,
		ReadOnly: &config.ReadOnlyConfig{PoolSize: 1, RetryInitial: 10 * time.Millisecond, RetryMax: 40 * time.Millisecond},
	}
}

// failingThen returns an engine constructor that fails n times with a
// catalog-like error, then boots a real read-only engine.
func failingThen(n int64, calls *atomic.Int64) func(*config.Config) (*engine.Engine, error) {
	return func(cfg *config.Config) (*engine.Engine, error) {
		if calls.Add(1) <= n {
			return nil, errors.New("boot SQL failed (attach iceberg catalog): HTTP 403 forbidden")
		}
		return engine.NewReadOnlyEngine(cfg)
	}
}

// TestReadOnlyBootRetries: a read-only engine that fails to boot is retried
// with backoff; until it boots, requests get Unavailable naming the cause;
// then it serves, without anyone restarting anything.
func TestReadOnlyBootRetries(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int64
	gate := make(chan struct{})
	newEng := failingThen(3, &calls)
	// Hold the fourth (successful) attempt until the test has looked at the
	// failing state.
	held := func(cfg *config.Config) (*engine.Engine, error) {
		if calls.Load() >= 3 {
			<-gate
		}
		return newEng(cfg)
	}
	var started atomic.Int32
	b := startReadOnly(ctx, readOnlyBootConfig(), time.Minute, held, func(*plane) { started.Add(1) })

	if calls.Load() != 1 {
		t.Fatalf("first boot not attempted synchronously: %d calls", calls.Load())
	}
	_, err := b.current()
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "failed to boot 1 time") {
		t.Fatalf("while down: err = %v, want Unavailable with the attempt count", err)
	}
	// The cause (the catalog's address and answer) is for the log, not the
	// caller.
	if strings.Contains(err.Error(), "403") {
		t.Fatalf("while down: the caller sees the boot error: %v", err)
	}
	select {
	case <-b.ready:
		t.Fatal("ready before the engine booted")
	default:
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, failures := b.snapshot(); failures >= 3 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if up, failures := b.snapshot(); up || failures < 3 {
		t.Fatalf("snapshot = up %v, failures %d; want down with 3 failures", up, failures)
	}
	close(gate)
	select {
	case <-b.ready:
	case <-time.After(30 * time.Second):
		t.Fatal("read-only engine never came up")
	}
	p, err := b.current()
	if err != nil || p == nil || !p.readOnly {
		t.Fatalf("after boot: plane %v, err %v", p, err)
	}
	if started.Load() != 1 {
		t.Fatalf("onReady ran %d times, want 1", started.Load())
	}
	if up, failures := b.snapshot(); !up || failures != 3 {
		t.Fatalf("snapshot = up %v, failures %d; want up after 3 failures", up, failures)
	}
	if got := b.close(); got != p {
		t.Fatal("close did not return the booted plane")
	}
	_ = p.engine.Close()
}

// TestReadOnlyBootStopsOnClose: after close no further boot is attempted
// (the context is left running, so only close can stop it).
func TestReadOnlyBootStopsOnClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int64
	b := startReadOnly(ctx, readOnlyBootConfig(), time.Minute, failingThen(1<<30, &calls), nil)
	time.Sleep(50 * time.Millisecond)
	if b.close() != nil {
		t.Fatal("a plane booted that never could")
	}
	time.Sleep(60 * time.Millisecond) // an attempt in flight finishes
	n := calls.Load()
	time.Sleep(200 * time.Millisecond)
	if calls.Load() != n {
		t.Fatalf("boot attempts went on after close: %d then %d", n, calls.Load())
	}
}

// TestReadOnlyBootClosedWhileBooting: an engine that finishes booting after
// close is closed, not published.
func TestReadOnlyBootClosedWhileBooting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var calls atomic.Int64
	gate := make(chan struct{})
	var booted atomic.Pointer[engine.Engine]
	newEng := func(cfg *config.Config) (*engine.Engine, error) {
		if calls.Add(1) == 1 {
			return nil, errors.New("refused")
		}
		<-gate
		e, err := engine.NewReadOnlyEngine(cfg)
		booted.Store(e)
		return e, err
	}
	var started atomic.Int32
	b := startReadOnly(ctx, readOnlyBootConfig(), time.Minute, newEng, func(*plane) { started.Add(1) })
	for calls.Load() < 2 {
		time.Sleep(5 * time.Millisecond)
	}
	if b.close() != nil {
		t.Fatal("close returned a plane before any booted")
	}
	close(gate)
	deadline := time.Now().Add(30 * time.Second)
	for booted.Load() == nil && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	e := booted.Load()
	if e == nil {
		t.Fatal("the held boot never finished")
	}
	if p, err := b.current(); p != nil || err == nil {
		t.Fatal("a plane was published after close")
	}
	select {
	case <-b.ready:
		t.Fatal("ready closed after close")
	default:
	}
	if _, err := e.Pool.Acquire(context.Background()); !errors.Is(err, engine.ErrPoolClosed) {
		t.Fatalf("the engine booted after close is still open: %v", err)
	}
}

// TestReadOnlyBootMetrics: the gauge says whether the read-only engine is up
// and the counter how many boots failed.
func TestReadOnlyBootMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	meter := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).Meter("test")
	srv := &DuckFlightSQLServer{}
	var calls atomic.Int64
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	srv.roBoot = startReadOnly(ctx, readOnlyBootConfig(), time.Minute, failingThen(1<<30, &calls), nil)
	defer srv.roBoot.close()
	g, err := buildServerGauges(meter, srv)
	if err != nil {
		t.Fatal(err)
	}
	defer g.stop()

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Gauge[int64]:
				got[m.Name] = d.DataPoints[0].Value
			case metricdata.Sum[int64]:
				got[m.Name] = d.DataPoints[0].Value
			}
		}
	}
	if v, ok := got["duckflight.read_only.available"]; !ok || v != 0 {
		t.Fatalf("available = %d (present %v), want 0", v, ok)
	}
	if got["duckflight.read_only.boot_failures"] < 1 {
		t.Fatalf("boot_failures = %d, want at least 1", got["duckflight.read_only.boot_failures"])
	}
}

// TestReadOnlyBootRefreshesClient: each retry boots with the client that
// RefreshCatalogClient reads then, so a corrected credential is picked up.
func TestReadOnlyBootRefreshesClient(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := readOnlyBootConfig()
	cfg.ReadOnly.IcebergClientID, cfg.ReadOnly.IcebergClientSecret = "ro-id", "wrong"
	var current atomic.Value
	current.Store("wrong")
	cfg.ReadOnly.RefreshCatalogClient = func() (string, string, error) { return "ro-id", current.Load().(string), nil }
	var seen atomic.Value
	b := startReadOnly(ctx, cfg, time.Minute, func(c *config.Config) (*engine.Engine, error) {
		seen.Store(c.ReadOnly.IcebergClientSecret)
		if c.ReadOnly.IcebergClientSecret != "right" {
			return nil, errors.New("401 unauthorized")
		}
		return engine.NewReadOnlyEngine(readOnlyBootConfig())
	}, nil)
	time.Sleep(50 * time.Millisecond)
	if seen.Load() != "wrong" {
		t.Fatalf("retried with %v", seen.Load())
	}
	current.Store("right")
	select {
	case <-b.ready:
	case <-time.After(30 * time.Second):
		t.Fatal("the corrected client was never used")
	}
	if cfg.ReadOnly.IcebergClientSecret != "wrong" {
		t.Fatal("the shared config was modified")
	}
	_ = b.close().engine.Close()
}
