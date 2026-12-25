//go:build duckdb_arrow

package ratelimit_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/fairtier/duckflight/internal/auth"
	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/ratelimit"
	"github.com/fairtier/duckflight/internal/server"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	goodToken = "good-token"
	jwtSecret = "test-jwt-secret-key-long-enough-for-hs256"
)

// startServer runs a server with the real auth middleware and the given
// limits, and returns a client of it.
func startServer(t *testing.T, cfg ratelimit.Config, disabled bool) *flightsql.Client {
	t.Helper()
	srv, err := server.New(&config.Config{
		MemoryLimit:  "256MB",
		MaxThreads:   2,
		QueryTimeout: "10s",
		PoolSize:     2,
	})
	require.NoError(t, err)
	authCfg := auth.Config{
		StaticTokens: []string{goodToken, "other-token", "unused-token"},
		Users:        map[string]string{"alice": "secret123", "bob": "hunter22"},
		JWTSecret:    []byte(jwtSecret),
		JWTTTL:       time.Hour,
	}
	if disabled {
		authCfg = auth.Config{Disabled: true}
	}
	if l := ratelimit.New(cfg); l != nil {
		authCfg.Throttle = l
	}
	mw, err := auth.Middleware(authCfg)
	require.NoError(t, err)
	fs := flight.NewServerWithMiddleware([]flight.ServerMiddleware{*mw})
	fs.RegisterFlightService(flightsql.NewFlightServer(srv))
	require.NoError(t, fs.Init("127.0.0.1:0"))
	go func() { _ = fs.Serve() }()
	t.Cleanup(func() {
		fs.Shutdown()
		_ = srv.Close()
	})
	cl, err := flightsql.NewClient(fs.Addr().String(), nil, nil,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = cl.Close() })
	return cl
}

// call runs one cheap RPC with the given authorization header ("" = none).
func call(cl *flightsql.Client, authz string) error {
	ctx := context.Background()
	if authz != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, "authorization", authz)
	}
	_, err := cl.GetCatalogs(ctx)
	return err
}

// login runs a Basic Handshake and returns the issued authorization header.
func login(cl *flightsql.Client, user, password string) (string, error) {
	ctx, err := cl.Client.AuthenticateBasicToken(context.Background(), user, password)
	if err != nil {
		return "", err
	}
	md, _ := metadata.FromOutgoingContext(ctx)
	if v := md.Get("authorization"); len(v) > 0 {
		return v[0], nil
	}
	return "", nil
}

var defaults = ratelimit.Config{
	PrincipalRPS: ratelimit.DefaultPrincipalRPS, PrincipalBurst: ratelimit.DefaultPrincipalBurst,
	AuthFailureRPS: ratelimit.DefaultAuthFailureRPS, AuthFailureBurst: ratelimit.DefaultAuthFailureBurst,
}

// TestUnauthenticatedFloodDoesNotBlockAuthenticatedUsers is the finding of
// the 2026-12-19 audit: one global bucket in front of authentication let a
// client without any credential spend it and lock every user out. All
// clients here share one address, as every client behind a reverse proxy
// does. After a flood of requests without a header, with junk tokens, and
// with wrong passwords for names that do not exist, every user still gets
// in, a credential the server has never seen before included.
func TestUnauthenticatedFloodDoesNotBlockAuthenticatedUsers(t *testing.T) {
	cl := startServer(t, defaults, false)
	for i := range 300 {
		var err error
		switch i % 3 {
		case 0:
			err = call(cl, "")
		case 1:
			err = call(cl, fmt.Sprintf("Bearer guess-%d", i))
		default:
			_, err = login(cl, fmt.Sprintf("nobody-%d", i), "x")
		}
		require.Error(t, err)
		if i%3 != 2 {
			require.Equal(t, codes.Unauthenticated, status.Code(err), "%v", err)
		}
	}
	for _, tok := range []string{goodToken, "other-token", "unused-token"} {
		require.NoError(t, call(cl, "Bearer "+tok), "static token %s", tok)
	}
	for user, pw := range map[string]string{"alice": "secret123", "bob": "hunter22"} {
		authz, err := login(cl, user, pw)
		require.NoError(t, err, "first login of %s", user)
		require.NoError(t, call(cl, authz), "issued token of %s", user)
	}
}

// TestFailedAuthLimit: past the burst, wrong passwords for one user are
// refused before they are checked, so a correct one guessed then is refused
// too. Other users, and bearer tokens, are unaffected.
func TestFailedAuthLimit(t *testing.T) {
	cl := startServer(t, ratelimit.Config{AuthFailureRPS: 0.001, AuthFailureBurst: 3}, false)
	for i := range 3 {
		_, err := login(cl, "alice", fmt.Sprintf("wrong-%d", i))
		require.Equal(t, codes.Unauthenticated, status.Code(err), "attempt %d: %v", i, err)
	}
	_, err := login(cl, "alice", "secret123")
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "correct password past the limit: %v", err)
	_, err = login(cl, "bob", "hunter22")
	require.NoError(t, err, "another user")
	require.NoError(t, call(cl, "Bearer "+goodToken), "a bearer token")
}

// TestGuessingBehindTrustedProxy: with the proxy trusted, one forwarded
// client guessing alice's password is refused, and alice, logging in through
// the same proxy from elsewhere, is not.
func TestGuessingBehindTrustedProxy(t *testing.T) {
	proxies, err := ratelimit.ParsePrefixes("127.0.0.1")
	require.NoError(t, err)
	cl := startServer(t, ratelimit.Config{AuthFailureRPS: 0.001, AuthFailureBurst: 3, TrustedProxies: proxies}, false)
	loginFrom := func(client, password string) error {
		ctx := metadata.AppendToOutgoingContext(context.Background(), "x-forwarded-for", client)
		_, err := cl.Client.AuthenticateBasicToken(ctx, "alice", password)
		return err
	}
	for i := range 3 {
		require.Equal(t, codes.Unauthenticated, status.Code(loginFrom("203.0.113.66", fmt.Sprintf("wrong-%d", i))))
	}
	require.Equal(t, codes.ResourceExhausted, status.Code(loginFrom("203.0.113.66", "secret123")), "the guesser")
	require.NoError(t, loginFrom("198.51.100.7", "secret123"), "alice from elsewhere")
}

// TestPrincipalLimit: an authenticated principal past its burst gets
// ResourceExhausted, and another principal does not. A user's password and
// the tokens issued for it are one principal; two static tokens are two.
func TestPrincipalLimit(t *testing.T) {
	cl := startServer(t, ratelimit.Config{PrincipalRPS: 0.001, PrincipalBurst: 10}, false)
	for i := range 10 {
		require.NoError(t, call(cl, "Bearer "+goodToken), "request %d", i)
	}
	err := call(cl, "Bearer "+goodToken)
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
	require.NoError(t, call(cl, "Bearer other-token"), "two static tokens are two principals")

	authz, err := login(cl, "alice", "secret123") // 1
	require.NoError(t, err)
	for i := range 9 {
		require.NoError(t, call(cl, authz), "alice request %d", i)
	}
	_, err = login(cl, "alice", "secret123")
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "login shares the token's bucket: %v", err)
	require.Equal(t, codes.ResourceExhausted, status.Code(call(cl, authz)))
}

// TestAnonymousLimit: with AUTH_DISABLED every request is one principal.
func TestAnonymousLimit(t *testing.T) {
	cl := startServer(t, ratelimit.Config{PrincipalRPS: 0.001, PrincipalBurst: 5}, true)
	for i := range 5 {
		require.NoError(t, call(cl, ""), "request %d", i)
	}
	require.Equal(t, codes.ResourceExhausted, status.Code(call(cl, "")))
}

// TestBIBurstPassesDefaults: the default limits let a BI tool's refresh
// burst through.
func TestBIBurstPassesDefaults(t *testing.T) {
	cl := startServer(t, defaults, false)
	for i := range 800 {
		require.NoError(t, call(cl, "Bearer "+goodToken), "request %d", i)
	}
}

// TestNoLimits: with both limits off nothing is refused.
func TestNoLimits(t *testing.T) {
	require.Nil(t, ratelimit.New(ratelimit.Config{}))
	cl := startServer(t, ratelimit.Config{}, false)
	for i := range 50 {
		_, err := login(cl, "alice", fmt.Sprintf("wrong-%d", i))
		require.Equal(t, codes.Unauthenticated, status.Code(err))
	}
	_, err := login(cl, "alice", "secret123")
	require.NoError(t, err)
}
