package ratelimit

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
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

// from is a request context from ip, forwarded for xff (none if empty).
func from(ip string, xff ...string) context.Context {
	ctx := peer.NewContext(context.Background(),
		&peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP(ip), Port: 40000}})
	if len(xff) > 0 {
		md := metadata.MD{}
		for _, v := range xff {
			md.Append("x-forwarded-for", v)
		}
		ctx = metadata.NewIncomingContext(ctx, md)
	}
	return ctx
}

// fail runs one wrong password for account from ctx and reports whether it
// was admitted to the check at all.
func fail(t *testing.T, l *Limits, ctx context.Context, account string) bool {
	t.Helper()
	a, err := l.AdmitPassword(ctx, account)
	if err != nil {
		if !isExhausted(err) {
			t.Fatalf("AdmitPassword: %v", err)
		}
		return false
	}
	a.Fail(ctx)
	return true
}

// login runs one right password for alice from ctx.
func login(l *Limits, ctx context.Context) error {
	a, err := l.AdmitPassword(ctx, "user:alice")
	if err != nil {
		return err
	}
	a.Succeed(ctx)
	return nil
}

func TestNewBothOffIsNil(t *testing.T) {
	if l := New(Config{}); l != nil {
		t.Fatalf("New(zero) = %v, want nil", l)
	}
	// A nil *Limits limits nothing.
	var l *Limits
	if err := login(l, from("192.0.2.1")); err != nil {
		t.Fatal(err)
	}
	if err := l.Allow(context.Background(), "p"); err != nil {
		t.Fatal(err)
	}
}

// TestAuthFailureLimit: a client that keeps failing for one user name is
// refused before the password is checked once its burst is spent, a right
// password included, and recovers at the rate.
func TestAuthFailureLimit(t *testing.T) {
	c := newClock()
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 5}, c)
	ctx := from("192.0.2.1")
	for i := range 5 {
		if !fail(t, l, ctx, "user:alice") {
			t.Fatalf("attempt %d refused within the burst", i)
		}
	}
	if fail(t, l, ctx, "user:alice") {
		t.Fatal("attempt past the burst was admitted")
	}
	// The right password is refused unchecked too: anything else would tell
	// a guesser which guess was right.
	if err := login(l, ctx); !isExhausted(err) {
		t.Fatalf("right password past the limit: %v, want ResourceExhausted", err)
	}
	if !fail(t, l, ctx, "user:bob") {
		t.Fatal("same client, other user refused")
	}
	if err := login(l, from("192.0.2.2")); err != nil {
		t.Fatalf("same user, other client refused: %v", err)
	}
	c.advance(time.Second)
	if !fail(t, l, ctx, "user:alice") {
		t.Fatal("no recovery after a second")
	}
	if fail(t, l, ctx, "user:alice") {
		t.Fatal("recovered more than the rate")
	}
}

// TestSuccessCostsNoFailureBudget: a right password gives its token back.
func TestSuccessCostsNoFailureBudget(t *testing.T) {
	c := newClock()
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 2}, c)
	ctx := from("192.0.2.1")
	for i := range 100 {
		if err := login(l, ctx); err != nil {
			t.Fatalf("login %d: %v", i, err)
		}
	}
	for i := range 2 {
		if !fail(t, l, ctx, "user:alice") {
			t.Fatalf("failure %d refused: budget spent by successes", i)
		}
	}
}

// TestTrustedProxy: behind a trusted proxy each forwarded client has its own
// budget, so one client guessing alice's password does not lock alice out
// at another; behind an untrusted one they all share the proxy's.
func TestTrustedProxy(t *testing.T) {
	c := newClock()
	proxies, err := ParsePrefixes("10.42.0.0/16")
	if err != nil {
		t.Fatal(err)
	}
	l := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 3, TrustedProxies: proxies}, c)
	attacker := from("10.42.0.9", "203.0.113.66")
	for range 10 {
		fail(t, l, attacker, "user:alice")
	}
	if err := login(l, attacker); !isExhausted(err) {
		t.Fatalf("attacker: %v, want ResourceExhausted", err)
	}
	// A spoofed left-hand entry does not move the attacker to a new budget.
	if err := login(l, from("10.42.0.9", "198.51.100.1, 203.0.113.66")); !isExhausted(err) {
		t.Fatalf("spoofed x-forwarded-for gave a new budget: %v", err)
	}
	if err := login(l, from("10.42.0.9", "198.51.100.7")); err != nil {
		t.Fatalf("other client behind the proxy: %v", err)
	}

	// The same proxy, untrusted: one budget for everyone behind it.
	u := newLimits(Config{AuthFailureRPS: 1, AuthFailureBurst: 3}, c)
	for range 10 {
		fail(t, u, from("10.42.0.9", "203.0.113.66"), "user:alice")
	}
	if err := login(u, from("10.42.0.9", "198.51.100.7")); !isExhausted(err) {
		t.Fatalf("untrusted proxy: %v, want one shared budget", err)
	}
}

func TestClientKey(t *testing.T) {
	proxies, err := ParsePrefixes("10.42.0.0/16, 10.0.0.7, fd00::/8")
	if err != nil {
		t.Fatal(err)
	}
	l := New(Config{AuthFailureRPS: 1, TrustedProxies: proxies})
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want string
	}{
		{"direct v4", from("192.0.2.7"), "192.0.2.7"},
		{"mapped v4", from("::ffff:192.0.2.7"), "192.0.2.7"},
		{"v6 by /64", from("2001:db8:1:2:3:4:5:6"), "2001:db8:1:2::/64"},
		{"untrusted peer ignores xff", from("192.0.2.7", "198.51.100.1"), "192.0.2.7"},
		{"trusted peer, one hop", from("10.42.3.4", "198.51.100.1"), "198.51.100.1"},
		{"two trusted hops", from("10.0.0.7", "198.51.100.1, 10.42.3.4"), "198.51.100.1"},
		{"split across headers", from("10.42.3.4", "6.6.6.6", "198.51.100.1"), "198.51.100.1"},
		{"spoofed left entry", from("10.42.3.4", "6.6.6.6, 198.51.100.1"), "198.51.100.1"},
		{"garbage stops the walk", from("10.42.3.4", "198.51.100.1, junk"), "10.42.3.4"},
		{"trusted peer without xff", from("10.42.3.4"), "10.42.3.4"},
		{"v6 behind trusted v6 proxy", from("fd00::1", "2001:db8:9:9::1"), "2001:db8:9:9::/64"},
	} {
		if got := l.clientKey(tc.ctx); got != tc.want {
			t.Errorf("%s: clientKey = %q, want %q", tc.name, got, tc.want)
		}
	}
	if _, err := ParsePrefixes("::ffff:10.0.0.0/104"); err == nil {
		t.Error("ParsePrefixes accepted a mapped prefix that would match nothing")
	}
	if _, err := ParsePrefixes("10.0.0.0/8,proxy"); err == nil {
		t.Error("ParsePrefixes accepted a host name")
	}
	if p, _ := ParsePrefixes("10.1.2.3/8"); p[0] != netip.MustParsePrefix("10.0.0.0/8") {
		t.Errorf("prefix not masked: %v", p)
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
}
