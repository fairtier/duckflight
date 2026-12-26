//go:build duckdb_arrow

package server_test

import (
	"context"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/server"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func newSecretsTestClient(t *testing.T, unrestricted bool) *flightsql.Client {
	t.Helper()
	ensureTestMetrics()
	srv, err := server.New(&config.Config{
		MemoryLimit: "256MB", MaxThreads: 2, QueryTimeout: "10s", PoolSize: 2,
		Unrestricted: unrestricted,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = srv.Close() })
	fs := flight.NewServerWithMiddleware(nil)
	fs.RegisterFlightService(flightsql.NewFlightServer(srv))
	require.NoError(t, fs.Init("localhost:0"))
	go func() { _ = fs.Serve() }()
	t.Cleanup(fs.Shutdown)
	cl, err := flightsql.NewClient(fs.Addr().String(), nil, nil,
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = cl.Close() })
	return cl
}

// TestClientSecretsRefused: on the locked-down main instance a client cannot
// create, replace or drop a secret, alone, in a script, prepared, or hidden in
// a schema probe. A client http secret would route the server's own catalog
// and storage requests through a proxy of the client's choosing, which the
// lockdown does not stop.
func TestClientSecretsRefused(t *testing.T) {
	cl := newSecretsTestClient(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	denied := func(t *testing.T, err error, q string) {
		t.Helper()
		require.Error(t, err, q)
		require.Equal(t, codes.PermissionDenied, status.Code(err), "%q: %v", q, err)
	}
	statements := []string{
		"CREATE SECRET proxy (TYPE http, HTTP_PROXY '127.0.0.1:1')",
		"create or replace temporary secret iceberg_secret (type http, bearer_token 'x')",
		"CREATE/**/SECRET/**/x(TYPE http)",
		"CREATE PERSISTENT SECRET IF NOT EXISTS x (TYPE http)",
		"DROP SECRET IF EXISTS s3_secret",
		"DROP TEMPORARY SECRET x",
		"SELECT 1; CREATE SECRET x (TYPE http, HTTP_PROXY '127.0.0.1:1')",
		"PREPARE p AS SELECT 1; CREATE SECRET x (TYPE http)",
		"EXPLAIN ANALYZE CREATE SECRET x (TYPE http)",
		"CREATE SECRET x (TYPE no_such_type)",
	}
	for _, q := range statements {
		_, err := cl.ExecuteUpdate(ctx, q)
		denied(t, err, q)

		info, err := cl.Execute(ctx, q)
		if err == nil {
			_, err = cl.DoGet(ctx, info.Endpoint[0].Ticket)
		}
		denied(t, err, q)

		ps, err := cl.Prepare(ctx, q)
		if err == nil {
			_, err = ps.ExecuteUpdate(ctx)
			_ = ps.Close(ctx)
		}
		denied(t, err, q)
	}
	// Nothing was created, whatever path was tried.
	got, err := queryString(ctx, cl, "SELECT count(*) FROM duckdb_secrets()")
	require.NoError(t, err)
	require.Equal(t, "0", got)

	// The word alone is enough outside SELECT/INSERT/UPDATE/DELETE: the
	// policy errs on refusing.
	_, err = cl.ExecuteUpdate(ctx, "CREATE TABLE secret (a INT)")
	denied(t, err, "CREATE TABLE secret")
	_, err = cl.ExecuteUpdate(ctx, "CREATE TABLE notes (secret VARCHAR)")
	require.Error(t, err, "the word in DDL is refused")
	// Reads and DML that only name it still run.
	_, err = cl.ExecuteUpdate(ctx, "CREATE TABLE notes (s VARCHAR)")
	require.NoError(t, err)
	_, err = cl.ExecuteUpdate(ctx, "INSERT INTO notes VALUES ('secret')")
	require.NoError(t, err)
	got, err = queryString(ctx, cl, "SELECT count(*) FROM notes WHERE s = 'secret'")
	require.NoError(t, err)
	require.Equal(t, "1", got)
	got, err = queryString(ctx, cl, "SELECT count(*) FROM duckdb_secrets() WHERE name <> 'secret'")
	require.NoError(t, err)
	require.Equal(t, "0", got)
}

// TestClientSecretsUnrestricted: an unrestricted instance takes client
// secrets as it always did.
func TestClientSecretsUnrestricted(t *testing.T) {
	cl := newSecretsTestClient(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := cl.ExecuteUpdate(ctx, "CREATE SECRET x (TYPE http, BEARER_TOKEN 'y')")
	require.NoError(t, err)
	got, err := queryString(ctx, cl, "SELECT count(*) FROM duckdb_secrets() WHERE name = 'x'")
	require.NoError(t, err)
	require.Equal(t, "1", got)
}

// TestClientAttachRefused: on the locked-down main instance a client cannot
// ATTACH or DETACH. An ATTACH that names no secret picks the server's by type,
// and attachments are instance-wide.
func TestClientAttachRefused(t *testing.T) {
	cl := newSecretsTestClient(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, q := range []string{
		"ATTACH ':memory:' AS scratch",
		"attach/**/':memory:'",
		"DETACH memory",
		"SELECT 1; ATTACH ':memory:' AS scratch",
		"ATTACH IF NOT EXISTS 'w' AS lake (TYPE iceberg, ENDPOINT 'http://127.0.0.1:1/catalog')",
	} {
		_, err := cl.ExecuteUpdate(ctx, q)
		require.Equal(t, codes.PermissionDenied, status.Code(err), "%q: %v", q, err)
	}
	got, err := queryString(ctx, cl, "SELECT count(*) FROM duckdb_databases() WHERE database_name = 'scratch'")
	require.NoError(t, err)
	require.Equal(t, "0", got)
}
