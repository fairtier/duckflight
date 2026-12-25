// Package ratelimit holds the two request limits the auth middleware applies:
// one per authenticated principal, after authentication, and one on failed
// authentication per client address, before a credential is checked.
//
// There is deliberately no global limit. One bucket shared by every caller,
// in front of authentication, let a client without any credential spend the
// whole budget and lock every real user out; a BI tool, which opens many
// requests at once, did the same to everyone else by accident.
package ratelimit

import (
	"context"
	"crypto/sha256"
	"net"
	"time"

	"github.com/fairtier/duckflight/internal/auth"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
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
	// maxKeys bounds each table: principals, addresses, known credentials.
	maxKeys = 10000
	// knownTTL is how long a credential that authenticated stays exempt
	// from its address's failure limit after its last success.
	knownTTL = time.Hour
	// anonymousPrincipal is the one principal of a server without
	// authentication, so the per-principal limit is a global one there.
	anonymousPrincipal = "anonymous"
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
}

// Limits implements [auth.Throttle]. A nil *Limits limits nothing.
type Limits struct {
	principals *keyed
	failures   *keyed
	known      *knownSet
	now        func() time.Time
}

// New returns the limits of cfg, or nil when both are off: a nil
// [auth.Throttle] is no limit at all.
func New(cfg Config) *Limits {
	l := &Limits{
		principals: newKeyed(cfg.PrincipalRPS, cfg.PrincipalBurst, maxKeys),
		failures:   newKeyed(cfg.AuthFailureRPS, cfg.AuthFailureBurst, maxKeys),
		now:        time.Now,
	}
	if l.principals == nil && l.failures == nil {
		return nil
	}
	if l.failures != nil {
		l.known = newKnownSet(knownTTL, maxKeys)
	}
	return l
}

var _ auth.Throttle = (*Limits)(nil)

// Admit runs before credential is checked, and refuses it unchecked when its
// address is over the failure limit — unless the very same credential
// authenticated within [knownTTL], so that a flood of bad credentials from
// one address (all clients behind one proxy share one) does not lock out the
// users already working from there. A credential the server has not yet seen
// succeed waits for the address to recover: that is the brute-force
// throttle, and the reason a check costs a token before it runs.
func (l *Limits) Admit(ctx context.Context, credential string) (auth.Attempt, error) {
	a := &attempt{l: l}
	if l == nil || l.failures == nil {
		return a, nil
	}
	now := l.now()
	a.digest = sha256.Sum256([]byte(credential))
	if credential != "" && l.known.has(a.digest, now) {
		return a, nil
	}
	a.addr = peerKey(ctx)
	if !l.failures.take(a.addr, now) {
		rejected.Add(ctx, 1, reasonAuthFailure)
		return nil, status.Error(codes.ResourceExhausted,
			"too many failed authentication attempts from this address; retry later")
	}
	a.charged = true
	return a, nil
}

// AdmitAnonymous is the per-principal limit of a server without
// authentication, where every request is the one anonymous principal.
func (l *Limits) AdmitAnonymous(ctx context.Context) error {
	return l.principal(ctx, anonymousPrincipal)
}

func (l *Limits) principal(ctx context.Context, principal string) error {
	if l == nil || l.principals == nil || l.principals.take(principal, l.now()) {
		return nil
	}
	rejected.Add(ctx, 1, reasonPrincipal)
	return status.Error(codes.ResourceExhausted, "rate limit exceeded")
}

type attempt struct {
	l       *Limits
	digest  [32]byte
	addr    string
	charged bool
}

// Fail keeps the token Admit took.
func (a *attempt) Fail(context.Context) {}

// Succeed gives the failure token back, remembers the credential, and then
// applies the principal's own limit.
func (a *attempt) Succeed(ctx context.Context, principal string, alsoKnown ...string) error {
	if a.l != nil && a.l.failures != nil {
		now := a.l.now()
		if a.charged {
			a.l.failures.refund(a.addr, now)
		}
		a.l.known.add(a.digest, now)
		for _, c := range alsoKnown {
			a.l.known.add(sha256.Sum256([]byte(c)), now)
		}
	}
	return a.l.principal(ctx, principal)
}

// peerKey is the client's address without the port; an IPv6 address counts
// by its /64, which one subscriber usually holds whole. No forwarding header
// is trusted: any client can write one.
func peerKey(ctx context.Context) string {
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return ""
	}
	if tcp, ok := p.Addr.(*net.TCPAddr); ok {
		if v4 := tcp.IP.To4(); v4 != nil {
			return v4.String()
		}
		return tcp.IP.Mask(net.CIDRMask(64, 128)).String() + "/64"
	}
	host, _, err := net.SplitHostPort(p.Addr.String())
	if err != nil {
		return p.Addr.String()
	}
	return host
}
