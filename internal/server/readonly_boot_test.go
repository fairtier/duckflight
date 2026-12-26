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
	for calls.Load() < 3 && time.Now().Before(deadline) {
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

// TestReadOnlyBootStopsOnClose: a server closed while its read-only engine is
// still failing makes no further attempts and leaks no engine.
func TestReadOnlyBootStopsOnClose(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int64
	b := startReadOnly(ctx, readOnlyBootConfig(), time.Minute, failingThen(1<<30, &calls), nil)
	time.Sleep(50 * time.Millisecond)
	if b.close() != nil {
		t.Fatal("a plane booted that never could")
	}
	cancel()
	time.Sleep(60 * time.Millisecond)
	n := calls.Load()
	time.Sleep(150 * time.Millisecond)
	if calls.Load() != n {
		t.Fatalf("boot attempts went on after close: %d then %d", n, calls.Load())
	}
}

// TestServerServesWithoutReadOnlyEngine: New succeeds while the read-only
// engine cannot boot, the main plane serves, and a read-only request is
// refused as Unavailable rather than served read-write.
func TestServerServesWithoutReadOnlyEngine(t *testing.T) {
	cfg := readOnlyBootConfig()
	// A catalog nothing answers on: the read-only instance's ATTACH fails.
	// The main instance has no catalog, so it boots.
	srv, err := New(&config.Config{MemoryLimit: cfg.MemoryLimit, MaxThreads: 1, PoolSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srv.Close() }()
	var calls atomic.Int64
	srv.roBoot = startReadOnly(context.Background(), cfg, time.Minute, failingThen(1<<30, &calls), nil)
	defer srv.roBoot.close()

	if p, err := srv.planeFor(context.Background()); err != nil || p != srv.rw {
		t.Fatalf("main plane: %v, %v", p, err)
	}
	if err := srv.rw.engine.ExecSQL(context.Background(), "probe", "SELECT 1"); err != nil {
		t.Fatalf("main engine: %v", err)
	}
	if srv.ReadOnlyEngine() != nil {
		t.Fatal("ReadOnlyEngine returned an engine that has not booted")
	}
	if len(srv.planes()) != 1 {
		t.Fatalf("planes = %d, want only the main one", len(srv.planes()))
	}
	select {
	case <-srv.ReadOnlyReady():
		t.Fatal("ReadOnlyReady closed while the engine is down")
	default:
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
