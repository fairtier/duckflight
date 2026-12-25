// Package ratelimit holds the two request limits the auth middleware applies:
// one per authenticated principal, after authentication, and one on failed
// password logins per client and user name, before a password is checked.
//
// There is deliberately no global limit. One bucket shared by every caller,
// in front of authentication, let a client without any credential spend the
// whole budget and lock every real user out.
package ratelimit

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"time"

	"github.com/fairtier/duckflight/internal/auth"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// Defaults, sized so that a BI tool's burst passes. Power BI or Excel over
// ODBC refreshing a model sends a metadata call per table and a prepare,
// FlightInfo and DoGet per query, hundreds of RPCs within a second or two,
// all under one credential.
const (
	DefaultPrincipalRPS     = 100
	DefaultPrincipalBurst   = 1000
	DefaultAuthFailureRPS   = 1
	DefaultAuthFailureBurst = 30
)

const (
	// maxPrincipals bounds the principal table.
	maxPrincipals = 10000
	// maxFailureKeys bounds the failed-login table (client × user name);
	// keys past it share one bucket. An entry is about a hundred bytes.
	maxFailureKeys = 100000
)

var rejected metric.Int64Counter

func init() {
	InitMetrics(noop.Meter{})
}

// InitMetrics re-initializes metric instruments with the given meter.
func InitMetrics(meter metric.Meter) {
	var err error
	rejected, err = meter.Int64Counter("flightsql.ratelimit.rejected",
		metric.WithDescription("Total number of requests rejected by rate limiting, by limit (principal/auth_failure)."),
	)
	if err != nil {
		panic(err)
	}
}

var (
	reasonPrincipal   = metric.WithAttributes(attribute.String("limit", "principal"))
	reasonAuthFailure = metric.WithAttributes(attribute.String("limit", "auth_failure"))
)

// Config sets both limits. A rate <= 0 turns that limit off; a burst <= 0
// is the rate rounded down, at least 1.
type Config struct {
	PrincipalRPS     float64
	PrincipalBurst   int
	AuthFailureRPS   float64
	AuthFailureBurst int
	// TrustedProxies are the addresses of reverse proxies in front of the
	// server. A request whose TCP peer is one of them counts as coming from
	// the right-most address in x-forwarded-for that is not.
	TrustedProxies []netip.Prefix
}

// ParsePrefixes parses a comma-separated list of CIDRs or bare addresses.
func ParsePrefixes(s string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for f := range strings.SplitSeq(s, ",") {
		f = strings.TrimSpace(f)
		if f == "" {
			continue
		}
		if p, err := netip.ParsePrefix(f); err == nil {
			// Addresses are unmapped before matching, so a mapped IPv4
			// prefix would match nothing.
			if p.Addr().Is4In6() {
				return nil, fmt.Errorf("%q: write an IPv4-mapped prefix as IPv4", f)
			}
			out = append(out, p.Masked())
			continue
		}
		a, err := netip.ParseAddr(f)
		if err != nil {
			return nil, fmt.Errorf("%q is neither a CIDR nor an address", f)
		}
		out = append(out, netip.PrefixFrom(a.Unmap(), a.Unmap().BitLen()))
	}
	return out, nil
}

// Limits implements [auth.Throttle]. A nil *Limits limits nothing.
type Limits struct {
	principals *keyed
	failures   *keyed
	trusted    []netip.Prefix
	now        func() time.Time
}

// New returns the limits of cfg, or nil when both are off: a nil
// [auth.Throttle] is no limit at all.
func New(cfg Config) *Limits {
	l := &Limits{
		principals: newKeyed(cfg.PrincipalRPS, cfg.PrincipalBurst, maxPrincipals),
		failures:   newKeyed(cfg.AuthFailureRPS, cfg.AuthFailureBurst, maxFailureKeys),
		trusted:    cfg.TrustedProxies,
		now:        time.Now,
	}
	if l.principals == nil && l.failures == nil {
		return nil
	}
	return l
}

var _ auth.Throttle = (*Limits)(nil)

// AdmitPassword runs before a password login is checked, and refuses it
// unchecked when its client has failed too often for that user name. A check
// costs a token and a right password gives it back, so only wrong passwords
// spend the budget.
//
// Nothing exempts a login from the limit: anything decided by the submitted
// password would answer an attacker's guess (refused unchecked if wrong,
// accepted if right) at full speed. Keying by client as well as user name is
// what keeps one client's guessing from locking that user out everywhere.
// Behind a proxy that is not in TrustedProxies every client has the proxy's
// address, so the key is in effect the user name alone.
//
// account is the key the caller counts the user name under (auth passes one
// shared key for every name that is not configured).
func (l *Limits) AdmitPassword(ctx context.Context, account string) (auth.Attempt, error) {
	a := &attempt{l: l}
	if l == nil || l.failures == nil {
		return a, nil
	}
	a.key = l.clientKey(ctx) + "|" + account
	if !l.failures.take(a.key, l.now()) {
		rejected.Add(ctx, 1, reasonAuthFailure)
		return nil, status.Error(codes.ResourceExhausted,
			"too many failed logins; retry later")
	}
	a.charged = true
	return a, nil
}

// Allow is the per-principal limit, applied after the principal has
// authenticated.
func (l *Limits) Allow(ctx context.Context, principal string) error {
	if l == nil || l.principals == nil || l.principals.take(principal, l.now()) {
		return nil
	}
	rejected.Add(ctx, 1, reasonPrincipal)
	return status.Error(codes.ResourceExhausted, "rate limit exceeded")
}

type attempt struct {
	l       *Limits
	key     string
	charged bool
}

// Fail keeps the token AdmitPassword took.
func (a *attempt) Fail(context.Context) {}

// Succeed gives the token back.
func (a *attempt) Succeed(context.Context) {
	if a.charged {
		a.l.failures.refund(a.key, a.l.now())
	}
}

// clientKey is the address a request counts under: its TCP peer, or, when the
// peer is a trusted proxy, the right-most x-forwarded-for entry that is not
// (each proxy appends the address it saw, so entries left of that one are
// whatever the client chose to send). An IPv6 address counts by its /64,
// which one subscriber usually holds whole.
func (l *Limits) clientKey(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return ""
	}
	addr, ok := addrOf(p.Addr)
	if !ok {
		return p.Addr.String()
	}
	if l.isTrusted(addr) {
		md, _ := metadata.FromIncomingContext(ctx)
		var hops []string
		for _, v := range md.Get("x-forwarded-for") {
			hops = append(hops, strings.Split(v, ",")...)
		}
		for i := len(hops) - 1; i >= 0; i-- {
			h, err := netip.ParseAddr(strings.TrimSpace(hops[i]))
			if err != nil {
				break // not an address a proxy wrote: stop at the last good one
			}
			addr = h.Unmap()
			if !l.isTrusted(addr) {
				break
			}
		}
	}
	if addr.Is4() {
		return addr.String()
	}
	return netip.PrefixFrom(addr, 64).Masked().String()
}

func (l *Limits) isTrusted(a netip.Addr) bool {
	for _, p := range l.trusted {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

func addrOf(a net.Addr) (netip.Addr, bool) {
	if tcp, ok := a.(*net.TCPAddr); ok {
		ip, ok := netip.AddrFromSlice(tcp.IP)
		return ip.Unmap(), ok
	}
	return netip.Addr{}, false
}
