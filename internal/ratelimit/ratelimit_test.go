package ratelimit

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// fakeClock is a settable clock for the limits under test.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newClock() *fakeClock { return &fakeClock{t: time.Unix(1_700_000_000, 0)} }

func from(ip string) context.Context {
	return fromAddr(&net.TCPAddr{IP: net.ParseIP(ip), Port: 40000})
}

func fromAddr(a net.Addr) context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{Addr: a})
}

func isExhausted(err error) bool { return status.Code(err) == codes.ResourceExhausted }

func newLimits(cfg Config, c *fakeClock) *Limits {
	l := New(cfg)
	l.now = c.now
	return l
}

// fail runs one refused credential check from ctx and reports whether it was
// admitted to the check at all.
func fail(t *testing.T, l *Limits, ctx context.Context, cred string) bool {
	t.Helper()
	a, err := l.Admit(ctx, cred)
	if err != nil {
		if !isExhausted(err) {
			t.Fatalf("Admit: %v", err)
		}
		return false
	}
	a.Fail(ctx)
	return true
}

func succeed(l *Limits, ctx context.Context, cred, principal string) error {
	a, err := l.Admit(ctx, cred)
	if err != nil {
		return err
	}
	return a.Succeed(ctx, principal)
}

func TestNewBothOffIsNil(t *testing.T) {
	if l := New(Config{}); l != nil {
		t.Fatalf("New(zero) = %v, want nil", l)
	}
	// A nil *Limits limits nothing.
	var l *Limits
	if err := succeed(l, from("192.0.2.1"), "Bearer x", "p"); err != nil {
		t.Fatal(err)
	}
	if err := l.AdmitAnonymous(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestAuthFailureLimit: an address that keeps failing is refused before its
// credential is checked, once its burst is spent, and recovers at the rate.
func TestAuthFailureLimit(t *testing.T) {
	c := newClock()
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 5}, c)
	ctx := from("192.0.2.1")
	for i := range 5 {
		if !fail(t, l, ctx, fmt.Sprintf("Bearer guess-%d", i)) {
			t.Fatalf("attempt %d refused within the burst", i)
		}
	}
	if fail(t, l, ctx, "Bearer guess-5") {
		t.Fatal("attempt past the burst was admitted")
	}
	// A correct guess now is refused unchecked too: that is the throttle.
	if err := succeed(l, ctx, "Bearer right", "p"); !isExhausted(err) {
		t.Fatalf("unknown credential from a throttled address: %v, want ResourceExhausted", err)
	}
	// Another address is unaffected.
	if !fail(t, l, from("192.0.2.2"), "Bearer guess") {
		t.Fatal("other address refused")
	}
	c.advance(time.Second)
	if !fail(t, l, ctx, "Bearer guess-6") {
		t.Fatal("no recovery after a second")
	}
	if fail(t, l, ctx, "Bearer guess-7") {
		t.Fatal("recovered more than the rate")
	}
}

// TestSuccessCostsNoFailureBudget: good credentials give their token back, so
// any number of them never spends the address's failure budget.
func TestSuccessCostsNoFailureBudget(t *testing.T) {
	c := newClock()
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 2}, c)
	ctx := from("192.0.2.1")
	for i := range 100 {
		if err := succeed(l, ctx, fmt.Sprintf("Bearer user-%d", i), "p"); err != nil {
			t.Fatalf("success %d: %v", i, err)
		}
	}
	if !fail(t, l, ctx, "Bearer bad-1") || !fail(t, l, ctx, "Bearer bad-2") {
		t.Fatal("failure budget spent by successes")
	}
}

// TestFloodDoesNotLockOutKnownCredential: a flood of bad credentials from the
// address an authenticated user shares (every client behind one proxy) leaves
// that user working.
func TestFloodDoesNotLockOutKnownCredential(t *testing.T) {
	c := newClock()
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 5, PrincipalRPS: 100, PrincipalBurst: 100}, c)
	proxy := from("10.0.0.1")
	if err := succeed(l, proxy, "Bearer good", "user:alice"); err != nil {
		t.Fatal(err)
	}
	for i := range 1000 {
		fail(t, l, proxy, fmt.Sprintf("Bearer bad-%d", i))
	}
	for i := range 50 {
		if err := succeed(l, proxy, "Bearer good", "user:alice"); err != nil {
			t.Fatalf("known credential refused during the flood (%d): %v", i, err)
		}
	}
	// It stays known for knownTTL after its last success, not its first.
	c.advance(knownTTL - time.Minute)
	if err := succeed(l, proxy, "Bearer good", "user:alice"); err != nil {
		t.Fatal(err)
	}
	c.advance(knownTTL - time.Minute)
	for i := range 1000 {
		fail(t, l, proxy, fmt.Sprintf("Bearer bad-again-%d", i))
	}
	if err := succeed(l, proxy, "Bearer good", "user:alice"); err != nil {
		t.Fatalf("known credential refused after a refresh: %v", err)
	}
}

// TestHandshakeTokenIsKnown: the bearer token a handshake issued is exempt as
// its password is, so a user who logs in during a flood can use the token.
func TestHandshakeTokenIsKnown(t *testing.T) {
	c := newClock()
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 1}, c)
	ctx := from("10.0.0.1")
	a, err := l.Admit(ctx, "Basic cred")
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Succeed(ctx, "user:alice", "Bearer issued"); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		fail(t, l, ctx, "Bearer bad")
	}
	if err := succeed(l, ctx, "Bearer issued", "user:alice"); err != nil {
		t.Fatalf("issued token refused: %v", err)
	}
}

// TestPrincipalLimit: each principal has its own bucket.
func TestPrincipalLimit(t *testing.T) {
	c := newClock()
	l := newLimits(Config{PrincipalRPS: 10, PrincipalBurst: 20}, c)
	ctx := from("192.0.2.1")
	for i := range 20 {
		if err := succeed(l, ctx, "Bearer a", "user:alice"); err != nil {
			t.Fatalf("request %d within the burst: %v", i, err)
		}
	}
	if err := succeed(l, ctx, "Bearer a", "user:alice"); !isExhausted(err) {
		t.Fatalf("past the burst: %v, want ResourceExhausted", err)
	}
	if err := succeed(l, ctx, "Bearer b", "user:bob"); err != nil {
		t.Fatalf("another principal refused: %v", err)
	}
	c.advance(100 * time.Millisecond)
	if err := succeed(l, ctx, "Bearer a", "user:alice"); err != nil {
		t.Fatalf("no refill: %v", err)
	}
}

func TestAnonymousIsOnePrincipal(t *testing.T) {
	c := newClock()
	l := newLimits(Config{PrincipalRPS: 1, PrincipalBurst: 2}, c)
	for _, ip := range []string{"192.0.2.1", "192.0.2.2"} {
		if err := l.AdmitAnonymous(from(ip)); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.AdmitAnonymous(from("192.0.2.3")); !isExhausted(err) {
		t.Fatalf("anonymous past the burst: %v, want ResourceExhausted", err)
	}
}

func TestPeerKey(t *testing.T) {
	for _, tc := range []struct {
		addr net.Addr
		want string
	}{
		{&net.TCPAddr{IP: net.ParseIP("192.0.2.7"), Port: 1}, "192.0.2.7"},
		{&net.TCPAddr{IP: net.ParseIP("::ffff:192.0.2.7"), Port: 1}, "192.0.2.7"},
		{&net.TCPAddr{IP: net.ParseIP("2001:db8:1:2:3:4:5:6"), Port: 1}, "2001:db8:1:2::/64"},
		{&net.UnixAddr{Name: "/run/x.sock", Net: "unix"}, "/run/x.sock"},
	} {
		if got := peerKey(fromAddr(tc.addr)); got != tc.want {
			t.Errorf("peerKey(%v) = %q, want %q", tc.addr, got, tc.want)
		}
	}
	// One IPv6 /64 is one address: rotating within it gains nothing.
	c := newClock()
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 1}, c)
	fail(t, l, from("2001:db8::1"), "Bearer x")
	if fail(t, l, from("2001:db8::2"), "Bearer y") {
		t.Fatal("second address of the same /64 had its own budget")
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
