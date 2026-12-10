//go:build duckdb_arrow

package session

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/engine"
)

// newTestManager has a pool of two and looks for idle sessions often.
func newTestManager(t *testing.T, txnGrace, txnWait time.Duration) *Manager {
	t.Helper()
	eng, err := engine.NewEngine(&config.Config{MemoryLimit: "256MB", MaxThreads: 2, PoolSize: 2})
	if err != nil {
		t.Fatal(err)
	}
	m := NewManager(eng.Pool, time.Hour)
	m.txnGrace, m.txnWait, m.reclaimEvery = txnGrace, txnWait, 10*time.Millisecond
	t.Cleanup(func() {
		m.CloseAll()
		_ = eng.Close()
	})
	return m
}

// use runs sql in session sid and leaves the session idle.
func use(t *testing.T, m *Manager, sid, sql string) *Session {
	t.Helper()
	sess, release, err := m.Acquire(t.Context(), sid)
	if err != nil {
		t.Fatalf("session %s: %v", sid, err)
	}
	defer release()
	if _, err := sess.Conn().ExecContext(t.Context(), sql); err != nil {
		t.Fatalf("session %s: %v", sid, err)
	}
	return sess
}

// borrow makes one call outside any session and returns how long it waited.
func borrow(t *testing.T, m *Manager) (time.Duration, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	start := time.Now()
	ac, err := m.Borrow(ctx)
	waited := time.Since(start)
	if err == nil {
		m.pool.Release(ac)
	}
	return waited, err
}

func alive(sess *Session) bool {
	sess.mu.Lock()
	defer sess.mu.Unlock()
	return !sess.evicted
}

// A session without a transaction gives way first, even if it was used later.
func TestOpenTransactionIsReclaimedLast(t *testing.T) {
	m := newTestManager(t, 0, time.Minute)
	txn := use(t, m, "txn", "BEGIN")
	plain := use(t, m, "plain", "SELECT 1")

	if _, err := borrow(t, m); err != nil {
		t.Fatal(err)
	}
	if !alive(txn) || alive(plain) {
		t.Fatalf("transaction alive = %v, plain session alive = %v; want true, false", alive(txn), alive(plain))
	}
}

// While every connection is in a transaction, a new call waits until the one
// idle for longest has been idle for the grace period.
func TestOpenTransactionHasGracePeriod(t *testing.T) {
	const grace = 500 * time.Millisecond
	m := newTestManager(t, grace, time.Minute)
	first := use(t, m, "first", "BEGIN")
	second := use(t, m, "second", "BEGIN")
	time.Sleep(grace / 2)
	use(t, m, "first", "SELECT 1") // no longer the one idle for longest

	if _, err := borrow(t, m); err != nil {
		t.Fatal(err)
	}
	if idle := time.Since(time.Unix(0, second.lastUsed.Load())); idle < grace {
		t.Errorf("a transaction was taken after %v, want at least %v", idle, grace)
	}
	if !alive(first) || alive(second) {
		t.Errorf("recently used alive = %v, idle alive = %v; want true, false", alive(first), alive(second))
	}
}

// If that takes too long, the call fails and says why; the transactions stay.
func TestHeldByTransactionsFailsClearly(t *testing.T) {
	m := newTestManager(t, time.Hour, 200*time.Millisecond)
	a, b := use(t, m, "a", "BEGIN"), use(t, m, "b", "BEGIN")

	waited, err := borrow(t, m)
	if !errors.Is(err, ErrHeldByTransactions) {
		t.Fatalf("err = %v, want ErrHeldByTransactions", err)
	}
	if waited < 200*time.Millisecond {
		t.Errorf("gave up after %v", waited)
	}
	if !alive(a) || !alive(b) {
		t.Error("a transaction was taken")
	}
}

// A connection that comes back ends the wait, without taking a transaction.
func TestWaitEndsWithAFreeConnection(t *testing.T) {
	m := newTestManager(t, time.Hour, time.Minute)
	txn := use(t, m, "txn", "BEGIN")
	busy, err := m.Borrow(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(200*time.Millisecond, func() { m.pool.Release(busy) })
	if _, err := borrow(t, m); err != nil {
		t.Fatal(err)
	}
	if !alive(txn) {
		t.Error("a transaction was taken")
	}
}
