//go:build duckdb_arrow

package engine

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fairtier/duckflight/internal/config"
)

// Without its background threads DuckDB's allocator keeps freed memory, and
// the process outgrows memory_limit until the container is killed.
func TestAllocatorBackgroundThreadsOn(t *testing.T) {
	ctx := context.Background()
	cfg := &config.Config{MemoryLimit: "256MiB", MaxThreads: 1, PoolSize: 1, ReadOnly: &config.ReadOnlyConfig{}}
	for name, open := range map[string]func(*config.Config) (*Engine, error){
		"main": NewEngine, "read-only": NewReadOnlyEngine,
	} {
		eng, err := open(cfg)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		ac, err := eng.Pool.Acquire(ctx)
		if err != nil {
			t.Fatalf("%s: Acquire: %v", name, err)
		}
		got, err := queryOne(ctx, ac, "SELECT current_setting('allocator_background_threads')::VARCHAR")
		if err != nil || got != "true" {
			t.Errorf("%s: allocator_background_threads = %q, %v; want true", name, got, err)
		}
		eng.Pool.Release(ac)
		_ = eng.Close()
	}
}

// A query that needs more than its share of memory and disk fails by itself.
// The server keeps running, and so does everybody else's query.
func TestQueryOverSpillLimitFails(t *testing.T) {
	ctx := context.Background()
	cfg := &config.Config{
		MemoryLimit: "64MB", MaxThreads: 2, PoolSize: 1,
		TempDirectory: filepath.Join(t.TempDir(), "spill"), TempMaxMiB: 8,
		// A client SET of the limit is only possible unrestricted.
		Unrestricted: true,
	}
	eng, err := NewEngine(cfg)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	defer func() { _ = eng.Close() }()

	ac, err := eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	if _, err := queryOne(ctx, ac, spillSQL); err == nil || !strings.Contains(err.Error(), "max_temp_directory_size") {
		t.Fatalf("query over the spill limit = %v, want an error naming max_temp_directory_size", err)
	}
	if got, err := queryOne(ctx, ac, "SELECT coalesce(sum(size), 0)::VARCHAR FROM duckdb_temporary_files()"); err != nil || got != "0" {
		t.Fatalf("spill space still in use after the failed query: %q bytes, %v", got, err)
	}
	if got, err := queryOne(ctx, ac, "SELECT 'ok'"); err != nil || got != "ok" {
		t.Fatalf("same connection afterwards = %q, %v", got, err)
	}

	// A client's own limit does not outlive its session.
	if _, err := ac.ExecContext(ctx, "SET max_temp_directory_size = '1GiB'"); err != nil {
		t.Fatalf("SET: %v", err)
	}
	eng.Pool.Discard(ac)
	ac, err = eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	defer eng.Pool.Release(ac)
	if got, err := queryOne(ctx, ac, "SELECT current_setting('max_temp_directory_size')"); err != nil || got != "8.0 MiB" {
		t.Fatalf("max_temp_directory_size after replacement = %q, %v", got, err)
	}
}

// The two instances share one volume, so their limits must add up to the
// configured one.
func TestInstancesShareSpillLimit(t *testing.T) {
	ctx := context.Background()
	cfg := &config.Config{
		MemoryLimit: "64MB", MaxThreads: 1, PoolSize: 1,
		TempDirectory: t.TempDir(), TempMaxMiB: 1536, ReadOnly: &config.ReadOnlyConfig{},
	}
	for want, open := range map[string]func(*config.Config) (*Engine, error){
		"1.1 GiB": NewEngine, "384.0 MiB": NewReadOnlyEngine,
	} {
		eng, err := open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		ac, err := eng.Pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := queryOne(ctx, ac, "SELECT current_setting('max_temp_directory_size')"); err != nil || got != want {
			t.Errorf("max_temp_directory_size = %q, %v; want %s", got, err, want)
		}
		eng.Pool.Release(ac)
		_ = eng.Close()
	}
}
