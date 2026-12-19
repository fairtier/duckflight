//go:build duckdb_arrow

package server_test

import (
	"context"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/fairtier/duckflight/internal/auth"
	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/server"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
)

// readOnlyHeaderOnly sends the read-only header and no credential.
type readOnlyHeaderOnly struct{}

func (readOnlyHeaderOnly) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{auth.ReadOnlyHeader: "true"}, nil
}

func (readOnlyHeaderOnly) RequireTransportSecurity() bool { return false }

// TestAnonymousReadOnlyHeader pins that a server running with AUTH_DISABLED
// still serves a request carrying the read-only header read-only, or refuses
// it when it has no read-only instance. The header used to be ignored
// without auth, and such a request was served read-write.
func TestAnonymousReadOnlyHeader(t *testing.T) {
	start := func(t *testing.T, readOnly bool) string {
		t.Helper()
		ensureTestMetrics()
		cfg := &config.Config{MemoryLimit: "256MB", MaxThreads: 2, QueryTimeout: "20s", PoolSize: 2}
		if readOnly {
			cfg.ReadOnly = &config.ReadOnlyConfig{PoolSize: 2, MemoryLimit: "128MB"}
		}
		srv, err := server.New(cfg)
		require.NoError(t, err)
		mw, err := auth.Middleware(auth.Config{Disabled: true})
		require.NoError(t, err)
		fs := flight.NewServerWithMiddleware([]flight.ServerMiddleware{*mw})
		fs.RegisterFlightService(flightsql.NewFlightServer(srv))
		require.NoError(t, fs.Init("localhost:0"))
		go func() { _ = fs.Serve() }()
		t.Cleanup(func() {
			fs.Shutdown()
			_ = srv.Close()
		})
		return fs.Addr().String()
	}
	dial := func(t *testing.T, addr string, header bool) *flightsql.Client {
		t.Helper()
		opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
		if header {
			opts = append(opts, grpc.WithPerRPCCredentials(readOnlyHeaderOnly{}))
		}
		c, err := flightsql.NewClient(addr, nil, nil, opts...)
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("with a read-only instance", func(t *testing.T) {
		addr := start(t, true)
		ro, rw := dial(t, addr, true), dial(t, addr, false)
		require.True(t, sqlInfoReadOnly(ctx, t, ro))
		_, err := ro.ExecuteUpdate(ctx, "CREATE TABLE anon_ro (i INT)")
		requireCode(t, codes.PermissionDenied, err)
		got, err := queryString(ctx, ro, "SELECT current_setting('enable_external_access')::VARCHAR")
		require.NoError(t, err)
		require.Equal(t, "false", got)

		require.False(t, sqlInfoReadOnly(ctx, t, rw))
		_, err = rw.ExecuteUpdate(ctx, "CREATE TABLE anon_rw (i INT)")
		require.NoError(t, err)
	})

	t.Run("without a read-only instance", func(t *testing.T) {
		addr := start(t, false)
		_, err := dial(t, addr, true).Execute(ctx, "SELECT 1")
		requireCode(t, codes.FailedPrecondition, err)
	})
}
