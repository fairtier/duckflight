// Package ratelimit holds the two request limits the auth middleware applies:
// one per authenticated principal, after authentication, and one on failed
// password logins per user name, before a password is checked.
//
// There is deliberately no global limit, and no limit keyed by the client's
// address. One bucket shared by every caller, in front of authentication, let
// a client without any credential spend the whole budget and lock every real
// user out. A bucket per address is the same bucket behind a reverse proxy,
// where every client has the proxy's address, and that is how a workspace
// exposes DuckFlight.
package ratelimit

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/fairtier/duckflight/internal/auth"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc/codes"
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
	// maxKeys bounds each table: principals, user names, known passwords.
	maxKeys = 10000
	// knownTTL is how long a password that logged in stays exempt from its
	// user name's failure limit after its last success.
	knownTTL = time.Hour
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

// AdmitPassword runs before a password login is checked, and refuses it
// unchecked when its user name is over the failure limit — unless the very
// same user name and password logged in within [knownTTL], so that someone
// guessing a user's password does not lock that user out of working. A
// password the server has not seen succeed waits for the user name to
// recover: that is the brute-force throttle, and the reason a check costs a
// token before it runs and a success gives it back.
//
// account is the key the caller counts the user name under (auth passes one
// shared key for every name that is not configured, so guessing names cannot
// fill the table).
func (l *Limits) AdmitPassword(ctx context.Context, account, username, password string) (auth.Attempt, error) {
	a := &attempt{l: l}
	if l == nil || l.failures == nil {
		return a, nil
	}
	now := l.now()
	a.digest = sha256.Sum256([]byte(username + "\x00" + password))
	if l.known.has(a.digest, now) {
		return a, nil
	}
	a.account = account
	if !l.failures.take(account, now) {
		rejected.Add(ctx, 1, reasonAuthFailure)
		return nil, status.Error(codes.ResourceExhausted,
			"too many failed logins for this user; retry later")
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
	digest  [32]byte
	account string
	charged bool
}

// Fail keeps the token AdmitPassword took.
func (a *attempt) Fail(context.Context) {}

// Succeed gives the token back and remembers the password.
func (a *attempt) Succeed(context.Context) {
	if a.l == nil || a.l.failures == nil {
		return
	}
	now := a.l.now()
	if a.charged {
		a.l.failures.refund(a.account, now)
	}
	a.l.known.add(a.digest, now)
}
