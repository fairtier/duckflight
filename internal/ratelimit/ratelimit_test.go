package ratelimit

import (
	"context"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeClock is a settable clock for the limits under test.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }

func isExhausted(err error) bool { return status.Code(err) == codes.ResourceExhausted }

func newLimits(cfg Config, c *fakeClock) *Limits {
	l := New(cfg)
	l.now = c.now
	return l
}

// fail runs one wrong password for user and reports whether it was
// admitted to the check at all.
func fail(t *testing.T, l *Limits, user, password string) bool {
	t.Helper()
	a, err := l.AdmitPassword(context.Background(), "user:"+user, user, password)
	if err != nil {
		if !isExhausted(err) {
			t.Fatalf("AdmitPassword: %v", err)
		}
		return false
	}
	a.Fail(context.Background())
	return true
}

// login runs one password login for alice.
func login(l *Limits, password string) error {
	a, err := l.AdmitPassword(context.Background(), "user:alice", "alice", password)
	if err != nil {
		return err
	}
	a.Succeed(context.Background())
	return nil
}

func TestNewBothOffIsNil(t *testing.T) {
	if l := New(Config{}); l != nil {
		t.Fatalf("New(zero) = %v, want nil", l)
	}
	// A nil *Limits limits nothing.
	var l *Limits
	if err := login(l, "pw"); err != nil {
		t.Fatal(err)
	}
	if err := l.Allow(context.Background(), "p"); err != nil {
		t.Fatal(err)
	}
}

// TestAuthFailureLimit: a user name that keeps failing is refused before its
// password is checked, once its burst is spent, and recovers at the rate.
func TestAuthFailureLimit(t *testing.T) {
	c := newClock()
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 5}, c)
	for i := range 5 {
		if !fail(t, l, "alice", fmt.Sprintf("guess-%d", i)) {
			t.Fatalf("attempt %d refused within the burst", i)
		}
	}
	if fail(t, l, "alice", "guess-5") {
		t.Fatal("attempt past the burst was admitted")
	}
	// A correct guess now is refused unchecked too: that is the throttle.
	if err := login(l, "right"); !isExhausted(err) {
		t.Fatalf("unknown password for a throttled user: %v, want ResourceExhausted", err)
	}
	// Another user is unaffected.
	if !fail(t, l, "bob", "guess") {
		t.Fatal("other user refused")
	}
	c.advance(time.Second)
	if !fail(t, l, "alice", "guess-6") {
		t.Fatal("no recovery after a second")
	}
	if fail(t, l, "alice", "guess-7") {
		t.Fatal("recovered more than the rate")
	}
}

// TestSuccessCostsNoFailureBudget: a right password gives its token back.
func TestSuccessCostsNoFailureBudget(t *testing.T) {
	c := newClock()
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 2}, c)
	for i := range 100 {
		c.advance(2 * knownTTL) // never known: every login is charged
		if err := login(l, "pw"); err != nil {
			t.Fatalf("login %d: %v", i, err)
		}
	}
	if !fail(t, l, "alice", "bad-1") || !fail(t, l, "alice", "bad-2") {
		t.Fatal("failure budget spent by successes")
	}
}

// TestGuessingDoesNotLockOutTheUser: someone guessing alice's password does
// not stop alice, who logged in before, from logging in again.
func TestGuessingDoesNotLockOutTheUser(t *testing.T) {
	c := newClock()
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 5}, c)
	if err := login(l, "pw"); err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		fail(t, l, "alice", fmt.Sprintf("bad-%d", i))
	}
	for i := range 50 {
		if err := login(l, "pw"); err != nil {
			t.Fatalf("known password refused during the guessing (%d): %v", i, err)
		}
	}
	// It stays known for knownTTL after its last success, not its first.
	c.advance(knownTTL - time.Minute)
	if err := login(l, "pw"); err != nil {
		t.Fatal(err)
	}
	c.advance(knownTTL - time.Minute)
	for i := range 1000 {
		fail(t, l, "alice", fmt.Sprintf("bad-again-%d", i))
	}
	if err := login(l, "pw"); err != nil {
		t.Fatalf("known password refused after a refresh: %v", err)
	}
	// Expired, it waits for the user name to recover like any guess.
	c.advance(knownTTL)
	for i := range 1000 {
		fail(t, l, "alice", fmt.Sprintf("bad-late-%d", i))
	}
	if err := login(l, "pw"); !isExhausted(err) {
		t.Fatalf("expired password: %v, want ResourceExhausted", err)
	}
}

// TestPrincipalLimit: each principal has its own bucket.
func TestPrincipalLimit(t *testing.T) {
	c := newClock()
	l := newLimits(Config{PrincipalRPS: 10, PrincipalBurst: 20}, c)
	ctx := context.Background()
	for i := range 20 {
		if err := l.Allow(ctx, "user:alice"); err != nil {
			t.Fatalf("request %d within the burst: %v", i, err)
		}
	}
	if err := l.Allow(ctx, "user:alice"); !isExhausted(err) {
		t.Fatalf("past the burst: %v, want ResourceExhausted", err)
	}
	if err := l.Allow(ctx, "user:bob"); err != nil {
		t.Fatalf("another principal refused: %v", err)
	}
	c.advance(100 * time.Millisecond)
	if err := l.Allow(ctx, "user:alice"); err != nil {
		t.Fatalf("no refill: %v", err)
	}
}

// TestKeysBounded: memory stays bounded however many keys appear; idle keys
// are dropped, and keys that do not fit share the overflow bucket.
func TestKeysBounded(t *testing.T) {
	c := newClock()
	k := newKeyed(1, 2, 10)
	for i := range 10 {
		k.take(fmt.Sprintf("k%d", i), c.now())
	}
	// Full map, none idle: new keys share the overflow bucket.
	if !k.take("new1", c.now()) || !k.take("new2", c.now()) {
		t.Fatal("overflow bucket refused within its burst")
	}
	if k.take("new3", c.now()) {
		t.Fatal("overflow bucket is not shared")
	}
	if n := k.size(); n != 10 {
		t.Fatalf("size = %d, want 10", n)
	}
	// Once the old keys refilled they are forgotten, making room.
	c.advance(2 * time.Second)
	if !k.take("new4", c.now()) {
		t.Fatal("no room after the sweep")
	}
	if n := k.size(); n != 1 {
		t.Fatalf("size after sweep = %d, want 1", n)
	}

	s := newKnownSet(time.Hour, 3)
	for i := range 10 {
		s.add([32]byte{byte(i)}, c.now())
	}
	if len(s.seen) > 3 {
		t.Fatalf("known set holds %d, want <= 3", len(s.seen))
	}
	if !s.has([32]byte{9}, c.now()) {
		t.Fatal("latest entry missing")
	}
}
