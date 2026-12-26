//go:build duckdb_arrow

package server_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/fairtier/duckflight/internal/auth"
	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/engine"
	"github.com/fairtier/duckflight/internal/server"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	rwToken = "rw-token-for-read-only-tests"
	roToken = "ro-token-for-read-only-tests"
)

// bearer sends a static token, and optionally the read-only header.
type bearer struct {
	token    string
	readOnly string
}

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	md := map[string]string{"authorization": "Bearer " + b.token}
	if b.readOnly != "" {
		md[auth.ReadOnlyHeader] = b.readOnly
	}
	return md, nil
}

func (bearer) RequireTransportSecurity() bool { return false }

type readOnlyFixture struct {
	addr string
}

func (f readOnlyFixture) dial(t *testing.T, creds *bearer) *flightsql.Client {
	t.Helper()
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if creds != nil {
		opts = append(opts, grpc.WithPerRPCCredentials(*creds))
	}
	c, err := flightsql.NewClient(f.addr, nil, nil, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func newReadOnlyFixture(t *testing.T, readOnly bool) readOnlyFixture {
	t.Helper()
	ensureTestMetrics()
	cfg := &config.Config{MemoryLimit: "256MB", MaxThreads: 2, QueryTimeout: "20s", PoolSize: 2}
	if readOnly {
		cfg.ReadOnly = &config.ReadOnlyConfig{PoolSize: 2, MemoryLimit: "128MB"}
	}
	srv, err := server.New(cfg)
	require.NoError(t, err)

	mw, err := auth.Middleware(auth.Config{
		StaticTokens:         []string{rwToken},
		ReadOnlyStaticTokens: []string{roToken},
		Users:                map[string]string{"admin": "admin-pass", "analyst": "analyst-pass"},
		ReadOnlyUsers:        []string{"analyst"},
		JWTSecret:            []byte(strings.Repeat("k", 32)),
	})
	require.NoError(t, err)
	fs := flight.NewServerWithMiddleware([]flight.ServerMiddleware{*mw})
	fs.RegisterFlightService(flightsql.NewFlightServer(srv))
	require.NoError(t, fs.Init("localhost:0"))
	go func() { _ = fs.Serve() }()
	t.Cleanup(func() {
		fs.Shutdown()
		_ = srv.Close()
	})
	return readOnlyFixture{addr: fs.Addr().String()}
}

func requireCode(t *testing.T, want codes.Code, err error, msgAndArgs ...any) {
	t.Helper()
	require.Error(t, err, msgAndArgs...)
	require.Equal(t, want, status.Code(err), append([]any{"%v"}, err)...)
}

func sqlInfoReadOnly(ctx context.Context, t *testing.T, c *flightsql.Client) bool {
	t.Helper()
	info, err := c.GetSqlInfo(ctx, []flightsql.SqlInfo{flightsql.SqlInfoFlightSqlServerReadOnly})
	require.NoError(t, err)
	rdr, err := c.DoGet(ctx, info.Endpoint[0].Ticket)
	require.NoError(t, err)
	defer rdr.Release()
	require.True(t, rdr.Next())
	rec := rdr.RecordBatch()
	require.EqualValues(t, 1, rec.NumRows())
	u := rec.Column(1).(*array.DenseUnion)
	child := u.Field(u.ChildID(0)).(*array.Boolean)
	return child.Value(int(u.ValueOffset(0)))
}

// TestReadOnlySessions drives the read-only boundary end to end through the
// Flight SQL server: credential → identity → read-only plane → statement
// policy, on every RPC that takes SQL.
func TestReadOnlySessions(t *testing.T) {
	f := newReadOnlyFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	rw := f.dial(t, &bearer{token: rwToken})
	ro := f.dial(t, &bearer{token: roToken})
	selfRO := f.dial(t, &bearer{token: rwToken, readOnly: "true"})

	// The read-write credential writes, but reads no local file either: the
	// main instance is locked down too.
	_, err := rw.ExecuteUpdate(ctx, "CREATE TABLE rw_only AS SELECT 1 AS i")
	require.NoError(t, err)
	_, err = queryString(ctx, rw, "SELECT count(*) FROM read_text('/proc/self/environ')")
	require.ErrorContains(t, err, "disabled by configuration")

	readOnlyClients := map[string]*flightsql.Client{"read-only token": ro, "self-restricted header": selfRO}
	for name, c := range readOnlyClients {
		t.Run(name, func(t *testing.T) {
			t.Run("reads", func(t *testing.T) {
				for q, want := range map[string]string{
					"SELECT 42":                         "42",
					"FROM range(3) SELECT count(*)":     "3",
					"WITH x AS (SELECT 2 AS a) FROM x":  "2",
					"SELECT current_setting('threads')": "2",
				} {
					got, err := queryString(ctx, c, q)
					require.NoError(t, err, q)
					require.Equal(t, want, got, q)
				}
				for _, q := range []string{"DESCRIBE SELECT 1 AS a", "SHOW TABLES", "EXPLAIN SELECT 1", "SUMMARIZE SELECT 1 AS a"} {
					_, err := queryString(ctx, c, q)
					require.NoError(t, err, q)
				}
			})

			t.Run("separate instance", func(t *testing.T) {
				// Tables of the main in-memory instance are not visible: the
				// read-only plane is a different DuckDB instance (an Iceberg
				// lake is attached to both — see the integration suite).
				_, err := queryString(ctx, c, "SELECT * FROM rw_only")
				require.Error(t, err)
				got, err := queryString(ctx, c, "SELECT current_setting('enable_external_access')::VARCHAR || ',' || current_setting('lock_configuration')::VARCHAR")
				require.NoError(t, err)
				require.Equal(t, "false,true", got)
			})

			t.Run("refused", func(t *testing.T) {
				for _, q := range []string{
					"CREATE TABLE t (i INT)",
					"CREATE TEMP TABLE t AS SELECT 1",
					"INSERT INTO rw_only VALUES (2)",
					"WITH x AS (SELECT 1) INSERT INTO rw_only SELECT * FROM x",
					"DROP TABLE rw_only",
					"COPY (SELECT 1) TO '/tmp/duckflight-ro-leak.csv'",
					"ATTACH ':memory:' AS m",
					"DETACH memory",
					"SET threads = 1",
					"PRAGMA threads = 1",
					"CALL pragma_version()",
					"LOAD json",
					"INSTALL json",
					"BEGIN TRANSACTION",
					"EXPLAIN ANALYZE SELECT 1",
					"SELECT * FROM read_text('/proc/self/environ')",
					"SELECT * FROM '/proc/self/environ'",
					"SELECT getenv('HOME')",
					"SELECT * FROM query('SELECT 1')",
					"SELECT * FROM duckdb_secrets()",
					"SELECT 1; DROP TABLE rw_only",
					"SELECT 1; SELECT 7",
					// DuckDB ends a `--` comment at '\r' too; the check
					// once did not, and passed these as EXPLAIN SELECT 1.
					"-- x\rCOPY (SELECT 1) TO '/tmp/duckflight-ro-cr-leak.csv';\nEXPLAIN SELECT 1",
					"EXPLAIN --x\rANALYZE COPY (SELECT 1) TO '/tmp/duckflight-ro-cr-leak.csv';\nSELECT 1",
				} {
					_, err := c.Execute(ctx, q)
					requireCode(t, codes.PermissionDenied, err, "execute %q", q)
					_, err = c.ExecuteUpdate(ctx, q)
					requireCode(t, codes.PermissionDenied, err, "update %q", q)
					_, err = c.Prepare(ctx, q)
					requireCode(t, codes.PermissionDenied, err, "prepare %q", q)
				}
				// A syntax error is the client's, not a policy refusal.
				_, err := c.Execute(ctx, "SELEC 1")
				requireCode(t, codes.InvalidArgument, err)
				// The schema probe is checked as the SQL it really runs.
				_, err = c.GetExecuteSchema(ctx, "SELECT 1) AS t; CREATE TABLE x (i INT); SELECT * FROM (SELECT 1")
				require.Error(t, err)
				_, err = c.GetExecuteSchema(ctx, "SELECT 1 AS a")
				require.NoError(t, err)
			})

			t.Run("prepared with parameters", func(t *testing.T) {
				st, err := c.Prepare(ctx, "SELECT ?::INT + 1")
				require.NoError(t, err)
				defer func() { _ = st.Close(ctx) }()
				params := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(
					[]arrow.Field{{Name: "p", Type: arrow.PrimitiveTypes.Int64}}, nil,
				))
				defer params.Release()
				params.Field(0).(*array.Int64Builder).Append(41)
				rec := params.NewRecordBatch()
				defer rec.Release()
				st.SetParameters(rec)
				info, err := st.Execute(ctx)
				require.NoError(t, err)
				got, err := drainString(ctx, c, info)
				require.NoError(t, err)
				require.Equal(t, "42", got)
			})

			t.Run("ingest", func(t *testing.T) {
				b := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(
					[]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int64}}, nil,
				))
				defer b.Release()
				b.Field(0).(*array.Int64Builder).Append(1)
				rec := b.NewRecordBatch()
				defer rec.Release()
				rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
				require.NoError(t, err)
				defer rdr.Release()
				_, err = c.ExecuteIngest(ctx, rdr, &flightsql.ExecuteIngestOpts{
					Table: "ingested",
					TableDefinitionOptions: &flightsql.TableDefinitionOptions{
						IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
						IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
					},
				})
				requireCode(t, codes.PermissionDenied, err)
			})

			t.Run("sql info", func(t *testing.T) {
				require.True(t, sqlInfoReadOnly(ctx, t, c))
			})

			t.Run("flight transaction", func(t *testing.T) {
				tx, err := c.BeginTransaction(ctx)
				require.NoError(t, err)
				info, err := tx.Execute(ctx, "SELECT 5")
				require.NoError(t, err)
				got, err := drainString(ctx, c, info)
				require.NoError(t, err)
				require.Equal(t, "5", got)
				_, err = tx.ExecuteUpdate(ctx, "CREATE TABLE in_txn (i INT)")
				requireCode(t, codes.PermissionDenied, err)
				require.NoError(t, tx.Commit(ctx))
			})
		})
	}

	t.Run("read-write sql info", func(t *testing.T) {
		require.False(t, sqlInfoReadOnly(ctx, t, rw))
	})

	t.Run("header cannot cross into a read-write transaction", func(t *testing.T) {
		tx, err := rw.BeginTransaction(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		// Same token, same transaction handle, but the request asks to be
		// read-only: it must not reach the read-write connection.
		hdr := metadata.AppendToOutgoingContext(ctx, auth.ReadOnlyHeader, "true")
		_, err = tx.Execute(hdr, "SELECT 1")
		require.NoError(t, err, "GetFlightInfo only registers the statement")
		_, err = tx.ExecuteUpdate(hdr, "SELECT 1")
		requireCode(t, codes.PermissionDenied, err)
	})

	t.Run("header values", func(t *testing.T) {
		for v, want := range map[string]codes.Code{"1": codes.PermissionDenied, "TRUE": codes.PermissionDenied, "false": codes.OK, "0": codes.OK, "yes": codes.InvalidArgument} {
			c := f.dial(t, &bearer{token: rwToken, readOnly: v})
			_, err := c.ExecuteUpdate(ctx, "CREATE TABLE IF NOT EXISTS hdr (i INT)")
			require.Equal(t, want, status.Code(err), "header %q: %v", v, err)
		}
	})

	t.Run("handshake users", func(t *testing.T) {
		c := f.dial(t, nil)
		analystCtx, err := c.Client.AuthenticateBasicToken(ctx, "analyst", "analyst-pass")
		require.NoError(t, err)
		_, err = c.ExecuteUpdate(analystCtx, "CREATE TABLE by_analyst (i INT)")
		requireCode(t, codes.PermissionDenied, err)
		got, err := queryString(analystCtx, c, "SELECT 9")
		require.NoError(t, err)
		require.Equal(t, "9", got)

		adminCtx, err := c.Client.AuthenticateBasicToken(ctx, "admin", "admin-pass")
		require.NoError(t, err)
		_, err = c.ExecuteUpdate(adminCtx, "CREATE TABLE by_admin (i INT)")
		require.NoError(t, err)
	})
}

// TestReadOnlyRequestWithoutReadOnlyEngine pins the fail-closed answer when a
// caller asks for read-only on a server that has no read-only instance: the
// request is refused, never quietly served read-write.
func TestReadOnlyRequestWithoutReadOnlyEngine(t *testing.T) {
	f := newReadOnlyFixture(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for _, c := range []*flightsql.Client{
		f.dial(t, &bearer{token: roToken}),
		f.dial(t, &bearer{token: rwToken, readOnly: "true"}),
	} {
		_, err := queryString(ctx, c, "SELECT 1")
		requireCode(t, codes.FailedPrecondition, err)
		_, err = c.ExecuteUpdate(ctx, "CREATE TABLE x (i INT)")
		requireCode(t, codes.FailedPrecondition, err)
		_, err = c.BeginTransaction(ctx)
		requireCode(t, codes.FailedPrecondition, err)
	}

	// Default behavior for the read-write credential is unchanged.
	rw := f.dial(t, &bearer{token: rwToken})
	_, err := rw.ExecuteUpdate(ctx, "CREATE TABLE x (i INT)")
	require.NoError(t, err)
	require.False(t, sqlInfoReadOnly(ctx, t, rw))
}

// TestReadOnlyMultiStatement pins how the read-only boundary meets scripts.
// A read-only request is one statement as DuckDB's parser splits the text it
// was sent, so a script is refused whole before any of it runs, even one of
// SELECTs only. Read-write sessions on the same server keep the run-once
// behavior: a script's leading statements are not executed twice.
func TestReadOnlyMultiStatement(t *testing.T) {
	f := newReadOnlyFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	rw := f.dial(t, &bearer{token: rwToken})
	ro := f.dial(t, &bearer{token: roToken})

	_, err := rw.ExecuteUpdate(ctx, "CREATE TABLE ms_rw (i INT)")
	require.NoError(t, err)

	t.Run("read-only refuses a script with any refused statement", func(t *testing.T) {
		for _, q := range []string{
			"SELECT 1; DROP TABLE ms_rw",
			"SELECT 1; SET threads = 1",
			"SET threads = 1; SELECT 1",
			"SELECT 1; SELECT 2; RESET threads",
			"SELECT 1; PRAGMA threads = 1",
			"SELECT 1; CREATE TEMP TABLE t AS SELECT 1; SELECT 2",
			"SELECT 1; INSERT INTO ms_rw VALUES (1)",
			"SELECT 1; COPY (SELECT 1) TO '/tmp/duckflight-ro-ms-leak.csv'",
			"SELECT 1; ATTACH ':memory:' AS m",
			"SELECT 1; LOAD json",
			"SELECT 1; BEGIN; SELECT 2; COMMIT",
			"SELECT 1; SELECT * FROM read_text('/proc/self/environ')",
			"SELECT 1; SELECT getenv('HOME')",
			"SELECT 1;\n-- comment\nCALL pragma_version()",
		} {
			_, err := ro.Execute(ctx, q)
			requireCode(t, codes.PermissionDenied, err, "execute %q", q)
			_, err = ro.ExecuteUpdate(ctx, q)
			requireCode(t, codes.PermissionDenied, err, "update %q", q)
			_, err = ro.Prepare(ctx, q)
			requireCode(t, codes.PermissionDenied, err, "prepare %q", q)

			tx, err := ro.BeginTransaction(ctx)
			require.NoError(t, err)
			_, err = tx.ExecuteUpdate(ctx, q)
			requireCode(t, codes.PermissionDenied, err, "txn update %q", q)
			require.NoError(t, tx.Rollback(ctx))
		}

		// Nothing leading those scripts took effect: the setting is
		// unchanged on the read-only instance, and the read-write table is
		// still there and empty.
		got, err := queryString(ctx, ro, "SELECT current_setting('threads')")
		require.NoError(t, err)
		require.Equal(t, "2", got)
		got, err = queryString(ctx, rw, "SELECT count(*) FROM ms_rw")
		require.NoError(t, err)
		require.Equal(t, "0", got)
	})

	t.Run("read-only refuses a script of SELECTs", func(t *testing.T) {
		_, err := queryString(ctx, ro, "SELECT 1; SELECT 2")
		requireCode(t, codes.PermissionDenied, err)
		// One statement with trailing semicolons is still one statement.
		got, err := queryString(ctx, ro, "SELECT 3;;")
		require.NoError(t, err)
		require.Equal(t, "3", got)
	})

	t.Run("read-write scripts run once", func(t *testing.T) {
		got, err := queryString(ctx, rw, "INSERT INTO ms_rw VALUES (1); SELECT count(*) FROM ms_rw")
		require.NoError(t, err)
		require.Equal(t, "1", got)
		_, err = rw.ExecuteUpdate(ctx, "INSERT INTO ms_rw VALUES (2); INSERT INTO ms_rw VALUES (3)")
		require.NoError(t, err)
		got, err = queryString(ctx, rw, "SELECT count(*) FROM ms_rw")
		require.NoError(t, err)
		require.Equal(t, "3", got)
		_, err = rw.ExecuteUpdate(ctx, "BEGIN TRANSACTION; INSERT INTO ms_rw VALUES (4); COMMIT")
		require.NoError(t, err)
		got, err = queryString(ctx, rw, "SELECT count(*) FROM ms_rw")
		require.NoError(t, err)
		require.Equal(t, "4", got)
	})
}

// TestReadOnlyEngineCannotBoot: New succeeds while the read-only instance
// cannot boot; the main instance serves; read-only requests, by credential
// and by header, answer Unavailable on every path rather than being served
// by the main instance; once the instance boots they are served by it.
func TestReadOnlyEngineCannotBoot(t *testing.T) {
	var refused atomic.Bool
	refused.Store(true)
	restore := server.SetReadOnlyEngineConstructor(func(cfg *config.Config) (*engine.Engine, error) {
		if refused.Load() {
			return nil, errors.New("boot SQL failed (attach iceberg catalog): HTTP 403")
		}
		return engine.NewReadOnlyEngine(cfg)
	})
	defer restore()
	ensureTestMetrics()
	cfg := &config.Config{
		MemoryLimit: "256MB", MaxThreads: 2, QueryTimeout: "20s", PoolSize: 2,
		ReadOnly: &config.ReadOnlyConfig{
			PoolSize: 1, MemoryLimit: "128MB",
			RetryInitial: 20 * time.Millisecond, RetryMax: 50 * time.Millisecond,
		},
	}
	srv, err := server.New(cfg)
	require.NoError(t, err, "the server must start while its read-only engine cannot")
	mw, err := auth.Middleware(auth.Config{StaticTokens: []string{rwToken}, ReadOnlyStaticTokens: []string{roToken}})
	require.NoError(t, err)
	fs := flight.NewServerWithMiddleware([]flight.ServerMiddleware{*mw})
	fs.RegisterFlightService(flightsql.NewFlightServer(srv))
	require.NoError(t, fs.Init("localhost:0"))
	go func() { _ = fs.Serve() }()
	t.Cleanup(func() { fs.Shutdown(); _ = srv.Close() })
	f := readOnlyFixture{addr: fs.Addr().String()}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	rw := f.dial(t, &bearer{token: rwToken})
	ro := f.dial(t, &bearer{token: roToken})
	selfRO := f.dial(t, &bearer{token: rwToken, readOnly: "true"})

	_, err = rw.ExecuteUpdate(ctx, "CREATE TABLE boot_t AS SELECT 1 AS i")
	require.NoError(t, err)
	got, err := queryString(ctx, rw, "SELECT i FROM boot_t")
	require.NoError(t, err)
	require.Equal(t, "1", got)
	require.Nil(t, srv.ReadOnlyEngine())

	for name, c := range map[string]*flightsql.Client{"read-only token": ro, "read-only header": selfRO} {
		_, err := c.Execute(ctx, "SELECT 1")
		requireCode(t, codes.Unavailable, err, name+": Execute")
		require.Contains(t, err.Error(), "read-only engine is not available yet")
		require.NotContains(t, err.Error(), "403", name+": the boot error reached the caller")
		_, err = c.Prepare(ctx, "SELECT 1")
		requireCode(t, codes.Unavailable, err, name+": Prepare")
		_, err = c.BeginTransaction(ctx)
		requireCode(t, codes.Unavailable, err, name+": BeginTransaction")
		// Metadata: the FlightInfo needs no engine; reading it does.
		info, err := c.GetTables(ctx, &flightsql.GetTablesOpts{})
		require.NoError(t, err, name+": GetTables")
		rdr, err := c.DoGet(ctx, info.Endpoint[0].Ticket)
		if err == nil {
			for rdr.Next() {
			}
			err = rdr.Err()
			rdr.Release()
		}
		requireCode(t, codes.Unavailable, err, name+": GetTables DoGet")
	}

	refused.Store(false)
	select {
	case <-srv.ReadOnlyReady():
	case <-time.After(30 * time.Second):
		t.Fatal("the read-only engine did not boot once it could")
	}
	got, err = queryString(ctx, ro, "SELECT 42")
	require.NoError(t, err)
	require.Equal(t, "42", got)
	_, err = ro.ExecuteUpdate(ctx, "CREATE TABLE boot_ro AS SELECT 1 AS i")
	requireCode(t, codes.PermissionDenied, err, "read-only write")
	require.True(t, sqlInfoReadOnly(ctx, t, ro))
}
