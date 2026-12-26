//go:build duckdb_arrow

package server

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/engine"
	"github.com/fairtier/duckflight/internal/session"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// defaultReadOnlyRetryInitial and defaultReadOnlyRetryMax bound the wait
	// between attempts to boot a read-only instance that failed to boot. It
	// doubles from the first to the second.
	defaultReadOnlyRetryInitial = 5 * time.Second
	defaultReadOnlyRetryMax     = 5 * time.Minute
)

// readOnlyBoot holds the read-only plane of a server whose read-only
// sessions are on. The plane may come up after the server: a read-only
// instance that cannot boot (its catalog client refused, the catalog down, a
// bad credential) must not take the main instance down with it, so the
// server starts without it and keeps trying in the background.
type readOnlyBoot struct {
	mu     sync.Mutex
	plane  *plane // nil until booted
	closed bool
	ready  chan struct{} // closed once plane is set
	// failures counts failed boot attempts, for the metric.
	failures int64
}

// newReadOnlyEngine boots the read-only instance; a variable so that tests
// can make it fail.
var newReadOnlyEngine = engine.NewReadOnlyEngine

// errReadOnlyStarting is the answer to a read-only request while the
// read-only instance is not up. Unavailable, because it is retryable: the
// server keeps trying to boot it. The boot error itself goes to the server
// log, not to the caller: it names the catalog's address and what it
// answered, and a read-only caller is the least trusted one.
func errReadOnlyStarting(failures int64) error {
	return status.Errorf(codes.Unavailable,
		"read-only engine is not available yet: it failed to boot %d time(s) and the server keeps retrying (the server log says why); retry later", failures)
}

// current returns the plane, or the error a read-only request gets while
// there is none.
func (b *readOnlyBoot) current() (*plane, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.plane == nil {
		return nil, errReadOnlyStarting(b.failures)
	}
	return b.plane, nil
}

// snapshot is for metrics: whether the plane is up, and how many boot
// attempts failed so far.
func (b *readOnlyBoot) snapshot() (up bool, failures int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.plane != nil, b.failures
}

// startReadOnly boots the read-only instance once, and if that fails, keeps
// trying in the background with exponential backoff until it boots or ctx
// ends. onReady starts what belongs to a booted plane (its session reaper,
// its reconciler); it runs once, outside the lock.
func startReadOnly(ctx context.Context, cfg *config.Config, resourceTTL time.Duration,
	newEngine func(*config.Config) (*engine.Engine, error), onReady func(*plane),
) *readOnlyBoot {
	b := &readOnlyBoot{ready: make(chan struct{})}
	if b.attempt(cfg, resourceTTL, newEngine, onReady) {
		return b
	}
	initial, maxWait := cfg.ReadOnly.RetryInitial, cfg.ReadOnly.RetryMax
	if initial <= 0 {
		initial = defaultReadOnlyRetryInitial
	}
	if maxWait <= 0 {
		maxWait = defaultReadOnlyRetryMax
	}
	go func() {
		retry := newEngine
		if refresh := cfg.ReadOnly.RefreshCatalogClient; refresh != nil {
			retry = func(cfg *config.Config) (*engine.Engine, error) {
				id, secret, err := refresh()
				if err != nil {
					return nil, fmt.Errorf("read the read-only catalog client again: %w", err)
				}
				c, ro := *cfg, *cfg.ReadOnly
				ro.IcebergClientID, ro.IcebergClientSecret = id, secret
				c.ReadOnly = &ro
				return newEngine(&c)
			}
		}
		wait := initial
		for {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			if b.attempt(cfg, resourceTTL, retry, onReady) {
				return
			}
			wait = min(2*wait, maxWait)
		}
	}()
	return b
}

// attempt boots the read-only instance once and reports whether the plane is
// up afterwards.
func (b *readOnlyBoot) attempt(cfg *config.Config, resourceTTL time.Duration,
	newEngine func(*config.Config) (*engine.Engine, error), onReady func(*plane),
) bool {
	eng, err := newEngine(cfg)
	if err != nil {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return true
		}
		b.failures++
		n := b.failures
		b.mu.Unlock()
		// The boot error names the failed step and DuckDB's answer, never
		// the statement: the secret statements carry credentials.
		slog.Warn("read-only engine failed to boot; the main engine serves, read-only requests answer UNAVAILABLE until it boots",
			slog.String("error", err.Error()), slog.Int64("attempt", n))
		return false
	}
	p := &plane{engine: eng, sessions: session.NewManager(eng.Pool, resourceTTL), readOnly: true}
	// Started before the plane is published, so nothing is served on it
	// without its reaper and reconciler.
	if onReady != nil {
		onReady(p)
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		p.sessions.CloseAll()
		_ = eng.Close()
		return true
	}
	b.plane = p
	n := b.failures
	close(b.ready)
	b.mu.Unlock()
	if n > 0 {
		slog.Info("read-only engine booted", slog.Int64("failed_attempts", n))
	}
	return true
}

// close stops further boots and returns the plane, if one booted, for the
// caller to close.
func (b *readOnlyBoot) close() *plane {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return b.plane
}

// ReadOnlyReady is closed once the read-only instance has booted. It is nil
// when read-only sessions are off.
func (s *DuckFlightSQLServer) ReadOnlyReady() <-chan struct{} {
	if s.roBoot == nil {
		return nil
	}
	return s.roBoot.ready
}
