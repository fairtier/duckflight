//go:build duckdb_arrow

package ratelimit_test

import (
	"context"
	"fmt"
	"net"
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
// limits, listening on 127.0.0.1.
func startServer(t *testing.T, cfg ratelimit.Config) string {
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
		Users:        map[string]string{"alice": "secret123"},
		JWTSecret:    []byte(jwtSecret),
		JWTTTL:       time.Hour,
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
	return fs.Addr().String()
}

// client dials addr from the local address from (127.0.0.0/8 is all
// loopback on Linux, so each is a distinct client address to the server).
func client(t *testing.T, addr, from string) *flightsql.Client {
	t.Helper()
	dialer := func(ctx context.Context, target string) (net.Conn, error) {
		d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(from)}}
		return d.DialContext(ctx, "tcp", target)
	}
	cl, err := flightsql.NewClient(addr, nil, nil,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(dialer),
	)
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

func requireLoopbackAlias(t *testing.T) {
	t.Helper()
	var lc net.ListenConfig
	l, err := lc.Listen(context.Background(), "tcp", "127.0.0.2:0")
	if err != nil {
		t.Skipf("127.0.0.2 is not usable here: %v", err)
	}
	_ = l.Close()
}

// TestUnauthenticatedFloodDoesNotBlockAuthenticatedUsers is the finding of
// the 2026-12-19 audit: one global bucket in front of authentication let a
// client without any credential spend it and lock every user out. Now a
// flood spends only its own address's failure budget. A user from another
// address is unaffected; a user already authenticated from the flooding
// address (all clients behind one proxy share one) keeps working too.
func TestUnauthenticatedFloodDoesNotBlockAuthenticatedUsers(t *testing.T) {
	requireLoopbackAlias(t)
	addr := startServer(t, ratelimit.Config{
		PrincipalRPS: 1000, PrincipalBurst: 1000,
		AuthFailureRPS: 0.001, AuthFailureBurst: 5,
	})
	attacker := client(t, addr, "127.0.0.1")
	sameAddrUser := client(t, addr, "127.0.0.1")
	otherAddrUser := client(t, addr, "127.0.0.2")

	require.NoError(t, call(sameAddrUser, "Bearer "+goodToken))

	exhausted := 0
	for i := range 200 {
		var err error
		if i%2 == 0 {
			err = call(attacker, "")
		} else {
			err = call(attacker, fmt.Sprintf("Bearer guess-%d", i))
		}
		require.Error(t, err)
		if status.Code(err) == codes.ResourceExhausted {
			exhausted++
		} else {
			require.Equal(t, codes.Unauthenticated, status.Code(err), "%v", err)
		}
	}
	require.Equal(t, 195, exhausted, "all but the burst of 5 refused unchecked")

	for range 20 {
		require.NoError(t, call(otherAddrUser, "Bearer other-token"), "user at another address")
		require.NoError(t, call(sameAddrUser, "Bearer "+goodToken), "known user at the flooding address")
	}
	// A credential the server has not seen succeed is refused unchecked from
	// the throttled address: otherwise the throttle would not stop guessing.
	err := call(attacker, "Bearer unused-token")
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
}

// TestFailedAuthLimit: past the burst, failed attempts from one address are
// refused before their credential is checked, Handshake included, so a
// correct password guessed then is refused too.
func TestFailedAuthLimit(t *testing.T) {
	addr := startServer(t, ratelimit.Config{AuthFailureRPS: 0.001, AuthFailureBurst: 3})
	cl := client(t, addr, "127.0.0.1")
	ctx := context.Background()

	for i := range 3 {
		_, err := cl.Client.AuthenticateBasicToken(ctx, "alice", fmt.Sprintf("wrong-%d", i))
		require.Equal(t, codes.Unauthenticated, status.Code(err), "attempt %d: %v", i, err)
	}
	_, err := cl.Client.AuthenticateBasicToken(ctx, "alice", "secret123")
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "correct password past the limit: %v", err)
	require.Equal(t, codes.ResourceExhausted, status.Code(call(cl, "Bearer "+goodToken)),
		"a static token not yet seen is refused unchecked as well")
}

// TestHandshakeTokenWorksDuringFlood: logging in with a known password
// during a flood yields a token that is usable at once.
func TestHandshakeTokenWorksDuringFlood(t *testing.T) {
	addr := startServer(t, ratelimit.Config{AuthFailureRPS: 0.001, AuthFailureBurst: 3})
	cl := client(t, addr, "127.0.0.1")
	ctx := context.Background()

	_, err := cl.Client.AuthenticateBasicToken(ctx, "alice", "secret123")
	require.NoError(t, err)
	for range 10 {
		_ = call(cl, "Bearer bogus")
	}
	ctx, err = cl.Client.AuthenticateBasicToken(ctx, "alice", "secret123")
	require.NoError(t, err, "known password refused during the flood")
	md, _ := metadata.FromOutgoingContext(ctx)
	require.NotEmpty(t, md.Get("authorization"))
	require.NoError(t, call(cl, md.Get("authorization")[0]), "freshly issued token refused")
}

// TestPrincipalLimit: an authenticated principal past its burst gets
// ResourceExhausted, and another principal does not.
func TestPrincipalLimit(t *testing.T) {
	addr := startServer(t, ratelimit.Config{PrincipalRPS: 0.001, PrincipalBurst: 10})
	cl := client(t, addr, "127.0.0.1")
	for i := range 10 {
		require.NoError(t, call(cl, "Bearer "+goodToken), "request %d", i)
	}
	err := call(cl, "Bearer "+goodToken)
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
	require.NoError(t, call(cl, "Bearer other-token"), "two static tokens are two principals")
}

// TestBIBurstPassesDefaults: the default limits let a BI tool's refresh
// burst through.
func TestBIBurstPassesDefaults(t *testing.T) {
	addr := startServer(t, ratelimit.Config{
		PrincipalRPS: ratelimit.DefaultPrincipalRPS, PrincipalBurst: ratelimit.DefaultPrincipalBurst,
		AuthFailureRPS: ratelimit.DefaultAuthFailureRPS, AuthFailureBurst: ratelimit.DefaultAuthFailureBurst,
	})
	cl := client(t, addr, "127.0.0.1")
	for i := range 800 {
		require.NoError(t, call(cl, "Bearer "+goodToken), "request %d", i)
	}
}

// TestNoLimits: with both limits off nothing is refused.
func TestNoLimits(t *testing.T) {
	require.Nil(t, ratelimit.New(ratelimit.Config{}))
	addr := startServer(t, ratelimit.Config{})
	cl := client(t, addr, "127.0.0.1")
	for range 50 {
		require.Equal(t, codes.Unauthenticated, status.Code(call(cl, "Bearer bad")))
	}
	require.NoError(t, call(cl, "Bearer "+goodToken))
}
