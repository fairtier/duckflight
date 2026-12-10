//go:build duckdb_arrow

package auth_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/fairtier/duckflight/internal/auth"
	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/server"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Clients that keep no cookies, all arriving over one network connection as
// they do behind a proxy that pools its upstream connections.

const (
	otherTestToken = "other-token"
	readOnlyToken  = "read-only-token"
)

// pooledClients starts a server and returns it with a function that makes
// clients sharing one connection to it.
func pooledClients(t *testing.T, poolSize int) (*server.DuckFlightSQLServer, func(token string, extraMD ...string) *pooledClient) {
	t.Helper()
	srv, err := server.New(&config.Config{
		MemoryLimit:  "256MB",
		MaxThreads:   2,
		QueryTimeout: "10s",
		PoolSize:     poolSize,
		ReadOnly:     &config.ReadOnlyConfig{PoolSize: poolSize},
	})
	require.NoError(t, err)
	mw, err := auth.Middleware(auth.Config{
		StaticTokens:         []string{sharedTestToken, otherTestToken},
		ReadOnlyStaticTokens: []string{readOnlyToken},
	})
	require.NoError(t, err)
	fs := flight.NewServerWithMiddleware([]flight.ServerMiddleware{*mw})
	fs.RegisterFlightService(flightsql.NewFlightServer(srv))
	require.NoError(t, fs.Init("localhost:0"))
	go func() { _ = fs.Serve() }()
	conn, err := grpc.NewClient(fs.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = conn.Close()
		fs.Shutdown()
		_ = srv.Close()
	})

	return srv, func(token string, extraMD ...string) *pooledClient {
		md := append([]string{"authorization", "Bearer " + token}, extraMD...)
		return &pooledClient{
			Client: &flightsql.Client{
				Client: flight.NewClientFromConn(conn, nil),
				Alloc:  memory.DefaultAllocator,
			},
			ctx: metadata.AppendToOutgoingContext(t.Context(), md...),
		}
	}
}

// pooledClient is a client together with the context that carries its
// credential.
type pooledClient struct {
	*flightsql.Client
	ctx context.Context
}

func (c *pooledClient) fetch(info *flight.FlightInfo, err error) (string, error) {
	if err != nil {
		return "", err
	}
	var rows []string
	for _, ep := range info.Endpoint {
		rdr, err := c.DoGet(c.ctx, ep.Ticket)
		if err != nil {
			return "", err
		}
		for rdr.Next() {
			rec := rdr.RecordBatch()
			for i := range int(rec.NumRows()) {
				vals := make([]string, rec.NumCols())
				for j := range vals {
					vals[j] = rec.Column(j).ValueStr(i)
				}
				rows = append(rows, strings.Join(vals, ","))
			}
		}
		err = rdr.Err()
		rdr.Release()
		if err != nil {
			return "", err
		}
	}
	return strings.Join(rows, ";"), nil
}

func (c *pooledClient) query(sql string) (string, error) {
	return c.fetch(c.Execute(c.ctx, sql))
}

func (c *pooledClient) mustQuery(t *testing.T, sql string) string {
	t.Helper()
	got, err := c.query(sql)
	require.NoError(t, err, sql)
	return got
}

// connState is what a statement can leave on its connection: every setting,
// the current schema, temporary objects, variables and prepared statements,
// and whether a transaction is open (its id then stays the same).
const connState = `SELECT
	(SELECT md5(string_agg(name || '=' || coalesce(value, ''), ',' ORDER BY name)) FROM duckdb_settings()),
	current_schema(),
	(SELECT count(*) FROM duckdb_tables() WHERE temporary),
	(SELECT count(*) FROM duckdb_views() WHERE temporary AND NOT internal),
	(SELECT count(*) FROM duckdb_variables()),
	(SELECT count(*) FROM duckdb_prepared_statements())`

const txnID = "SELECT current_transaction_id()"

// TestNoSessionLeavesNothingBehind: with a pool of one, the next request gets
// the slot the previous one used, and must find it as it was.
func TestNoSessionLeavesNothingBehind(t *testing.T) {
	const slow = "SELECT count(*) FROM range(100000000) a, range(100000) b WHERE a.range % 7 = b.range % 5"
	_, connect := pooledClients(t, 1)
	a, b := connect(sharedTestToken), connect(sharedTestToken)
	a.mustQuery(t, "CREATE SCHEMA other")

	want := b.mustQuery(t, connState)

	query := func(sql string) func() error {
		return func() error { _, err := a.query(sql); return err }
	}
	tests := []struct {
		name    string
		run     func() error
		wantErr bool
	}{
		{name: "setting", run: query("SET search_path = 'other'")},
		{name: "schema", run: query("USE other")},
		{name: "variable", run: query("SET VARIABLE v = 1")},
		{name: "temporary table", run: query("CREATE TEMP TABLE tmp AS SELECT 1 AS x")},
		{name: "prepared in SQL", run: query("PREPARE p AS SELECT 1")},
		{name: "setting through a table function", run: query("FROM enable_profiling()")},
		{name: "temporary table through EXPLAIN", run: query("EXPLAIN ANALYZE CREATE TEMP TABLE tmp AS SELECT 1 AS x")},
		{name: "open transaction in a script", run: query("BEGIN; CREATE TABLE never (x INT); SET search_path = 'other'; SELECT 1")},
		{name: "failing script", run: query("SET search_path = 'other'; BEGIN; SELECT * FROM no_such_table"), wantErr: true},
		{name: "update", run: func() error {
			_, err := a.ExecuteUpdate(a.ctx, "CREATE TEMP TABLE tmp AS SELECT 1 AS x")
			return err
		}},
		{name: "schema request", run: func() error {
			_, err := a.GetExecuteSchema(a.ctx, "SELECT 1) t; SET search_path = 'other'; SELECT * FROM (SELECT 1")
			return err
		}},
		{name: "prepared statement", run: func() error {
			st, err := a.Prepare(a.ctx, "SET search_path = 'other'")
			if err != nil {
				return err
			}
			_, err = a.fetch(st.Execute(a.ctx))
			return err
		}},
		{name: "canceled by the client", wantErr: true, run: func() error {
			ctx, cancel := context.WithTimeout(a.ctx, 300*time.Millisecond)
			defer cancel()
			canceled := &pooledClient{Client: a.Client, ctx: ctx}
			_, err := canceled.query("SET search_path = 'other'; BEGIN; " + slow)
			return err
		}},
		{name: "transaction handle, rolled back", run: func() error {
			txn, err := a.BeginTransaction(a.ctx)
			if err != nil {
				return err
			}
			if _, err := a.fetch(txn.Execute(a.ctx, "SET search_path = 'other'; CREATE TEMP TABLE tmp AS SELECT 1 AS x")); err != nil {
				return err
			}
			return txn.Rollback(a.ctx)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.run(); (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, want error %v", err, tt.wantErr)
			}
			require.Equal(t, want, b.mustQuery(t, connState))
			require.NotEqual(t, b.mustQuery(t, txnID), b.mustQuery(t, txnID), "a transaction is still open")
			require.Equal(t, "0", b.mustQuery(t, "SELECT count(*) FROM duckdb_tables() WHERE table_name = 'never'"))
		})
	}
}

// TestNoSessionTransactionsAreSeparate: the transaction handle alone keeps two
// clients' transactions apart, for every way of running a statement in one.
func TestNoSessionTransactionsAreSeparate(t *testing.T) {
	srv, connect := pooledClients(t, 4)
	a, b, outside := connect(sharedTestToken), connect(sharedTestToken), connect(sharedTestToken)
	outside.mustQuery(t, "CREATE TABLE acc (who VARCHAR, n BIGINT)")
	const count = "SELECT count(*) FROM acc"

	txnA, err := a.BeginTransaction(a.ctx)
	require.NoError(t, err)
	txnB, err := b.BeginTransaction(b.ctx)
	require.NoError(t, err)

	// Plain statement, prepared statement with parameters, bulk ingest.
	_, err = txnA.ExecuteUpdate(a.ctx, "INSERT INTO acc VALUES ('a', 1)")
	require.NoError(t, err)
	st, err := txnA.Prepare(a.ctx, "INSERT INTO acc VALUES (?, 2)")
	require.NoError(t, err)
	st.SetParameters(stringRecord("a"))
	n, err := st.ExecuteUpdate(a.ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
	require.NoError(t, st.Close(a.ctx))
	require.NoError(t, ingest(a, "ingested", "a", txnA.ID()))

	inTxn := func(c *pooledClient, txn *flightsql.Txn, sql string) string {
		got, err := c.fetch(txn.Execute(c.ctx, sql))
		require.NoError(t, err, sql)
		return got
	}
	require.Equal(t, "2", inTxn(a, txnA, count), "A sees its own writes")
	require.Equal(t, "0", inTxn(b, txnB, count), "B must not")
	require.Equal(t, "0", outside.mustQuery(t, count))

	// Settings and temporary tables belong to the transaction too.
	inTxn(a, txnA, "CREATE TEMP TABLE tmp AS SELECT 42 AS x")
	require.Equal(t, "42", inTxn(a, txnA, "SELECT x FROM tmp"))
	_, err = b.fetch(txnB.Execute(b.ctx, "SELECT x FROM tmp"))
	require.Error(t, err)

	// B's commit is B's alone, and so is A's rollback.
	_, err = txnB.ExecuteUpdate(b.ctx, "INSERT INTO acc VALUES ('b', 1)")
	require.NoError(t, err)
	require.NoError(t, txnB.Commit(b.ctx))
	require.Equal(t, "b", outside.mustQuery(t, "SELECT string_agg(who, ',') FROM acc"))
	require.NoError(t, txnA.Rollback(a.ctx))
	require.Equal(t, "b", outside.mustQuery(t, "SELECT string_agg(who, ',') FROM acc"))
	_, err = outside.query("SELECT * FROM ingested")
	require.Error(t, err, "the ingest was rolled back")

	pool := srv.Engine().Pool
	require.Eventually(t, func() bool { return pool.Len() == pool.Cap() }, 5*time.Second, 20*time.Millisecond,
		"an ended transaction must give its connection back")
}

// TestNoSessionStatements: what needs no transaction works without a session,
// with another client's calls in between.
func TestNoSessionStatements(t *testing.T) {
	_, connect := pooledClients(t, 2)
	a, b := connect(sharedTestToken), connect(sharedTestToken)

	t.Run("bound parameters", func(t *testing.T) {
		stA, err := a.Prepare(a.ctx, "SELECT ? || '!'")
		require.NoError(t, err)
		stB, err := b.Prepare(b.ctx, "SELECT ? || '!'")
		require.NoError(t, err)
		stA.SetParameters(stringRecord("a"))
		stB.SetParameters(stringRecord("b"))
		infoA, errA := stA.Execute(a.ctx)
		infoB, errB := stB.Execute(b.ctx)
		gotB, err := b.fetch(infoB, errB)
		require.NoError(t, err)
		gotA, err := a.fetch(infoA, errA)
		require.NoError(t, err)
		require.Equal(t, "a! b!", gotA+" "+gotB)
	})

	t.Run("bulk ingest", func(t *testing.T) {
		// At once: neither may end up with the other's rows.
		errs := make(chan error, 2)
		for name, c := range map[string]*pooledClient{"a": a, "b": b} {
			go func() {
				var err error
				for range 50 {
					err = errors.Join(err, ingest(c, "from_"+name, name, nil))
				}
				errs <- err
			}()
		}
		require.NoError(t, errors.Join(<-errs, <-errs))
		require.Equal(t, "a,50", a.mustQuery(t, "SELECT v, count(*) FROM from_a GROUP BY v"))
		require.Equal(t, "b,50", b.mustQuery(t, "SELECT v, count(*) FROM from_b GROUP BY v"))
		require.Equal(t, "0", a.mustQuery(t, "SELECT count(*) FROM duckdb_views() WHERE NOT internal"))
	})

	t.Run("cancel", func(t *testing.T) {
		info, err := a.Execute(a.ctx, "SELECT count(*) FROM range(100000000) t1, range(100000000) t2")
		require.NoError(t, err)
		done := make(chan error, 1)
		go func() { _, err := a.fetch(info, nil); done <- err }()
		require.Eventually(t, func() bool {
			res, err := a.CancelFlightInfo(a.ctx, &flight.CancelFlightInfoRequest{Info: info})
			// The second when it had not started yet.
			return err == nil && (res.Status == flight.CancelStatusCancelling || res.Status == flight.CancelStatusCancelled)
		}, 5*time.Second, 50*time.Millisecond)
		require.Equal(t, "1", b.mustQuery(t, "SELECT 1"))
		require.Error(t, <-done)
	})

	t.Run("results fetched out of order", func(t *testing.T) {
		infoA, errA := a.Execute(a.ctx, "SELECT 'a'")
		infoB, errB := b.Execute(b.ctx, "SELECT 'b'")
		gotB, err := b.fetch(infoB, errB)
		require.NoError(t, err)
		gotA, err := a.fetch(infoA, errA)
		require.NoError(t, err)
		require.Equal(t, "a b", gotA+" "+gotB)
	})
}

// TestNoSessionRefusesBegin: a lone BEGIN would be forgotten with its
// connection, leaving the client in autocommit without knowing it.
func TestNoSessionRefusesBegin(t *testing.T) {
	_, connect := pooledClients(t, 2)
	a := connect(sharedTestToken)
	_, err := a.query("BEGIN")
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	_, err = a.ExecuteUpdate(a.ctx, "BEGIN TRANSACTION")
	require.Error(t, err)
	require.Equal(t, "1", a.mustQuery(t, "BEGIN; SELECT 1"), "a script keeps its connection to the end")

	// In a Flight transaction there is something for it to act on.
	txn, err := a.BeginTransaction(a.ctx)
	require.NoError(t, err)
	_, err = a.fetch(txn.Execute(a.ctx, "BEGIN"))
	require.NoError(t, err)
	require.NoError(t, txn.Rollback(a.ctx))
}

// TestFirstTransactionIsInTheSession: a client that keeps cookies may begin a
// transaction before it has one. What it then runs without naming the
// transaction, as ADBC does for bulk ingest, must still be part of it.
func TestFirstTransactionIsInTheSession(t *testing.T) {
	addr, _ := newSessionTestServer(t)
	ctx := t.Context()
	c := &pooledClient{Client: dialTokenWithCookies(t, addr, flight.NewCookieMiddleware()), ctx: ctx}

	txn, err := c.BeginTransaction(ctx)
	require.NoError(t, err)
	require.NoError(t, ingest(c, "rows", "x", nil))
	c.mustQuery(t, "CREATE TEMP TABLE kept AS SELECT 1 AS x")
	require.NoError(t, txn.Commit(ctx))
	require.Equal(t, "1", c.mustQuery(t, "SELECT x FROM kept"), "the session outlives the transaction")

	txn, err = c.BeginTransaction(ctx)
	require.NoError(t, err)
	require.NoError(t, ingest(c, "rows", "x", nil))
	require.Equal(t, "2", c.mustQuery(t, "SELECT count(*) FROM rows"))
	require.NoError(t, txn.Rollback(ctx))
	require.Equal(t, "1", c.mustQuery(t, "SELECT count(*) FROM rows"))
}

// TestNoSessionIdleTransactionsDoNotBlock: transactions left open by idle
// clients must not hold every connection against everyone else.
func TestNoSessionIdleTransactionsDoNotBlock(t *testing.T) {
	_, connect := pooledClients(t, 2)
	a := connect(sharedTestToken)
	var idle []*flightsql.Txn
	for range 2 {
		txn, err := a.BeginTransaction(a.ctx)
		require.NoError(t, err)
		idle = append(idle, txn)
	}
	ctx, cancel := context.WithTimeout(a.ctx, 5*time.Second)
	defer cancel()
	other := &pooledClient{Client: a.Client, ctx: ctx}
	require.Equal(t, "1", other.mustQuery(t, "SELECT 1"))

	// The longest idle one gave way, and its client is told.
	_, err := a.fetch(idle[0].Execute(a.ctx, "SELECT 1"))
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
}

// TestTokensNeverShareSession: two people with different tokens have nothing
// in common, not even over one connection with one and the same cookie.
func TestTokensNeverShareSession(t *testing.T) {
	_, connect := pooledClients(t, 4)
	cookie := mintedCookie(t, connect(sharedTestToken))
	for name, extra := range map[string][]string{"no cookie": nil, "same cookie": {"cookie", cookie}} {
		t.Run(name, func(t *testing.T) {
			a, b := connect(sharedTestToken, extra...), connect(otherTestToken, extra...)
			want := b.mustQuery(t, connState)
			a.mustQuery(t, "CREATE TEMP TABLE tmp AS SELECT 1 AS x")
			a.mustQuery(t, "SET search_path = 'temp'")
			require.Equal(t, want, b.mustQuery(t, connState))

			table := strings.ReplaceAll(name, " ", "_")
			b.mustQuery(t, "CREATE TABLE "+table+" (x INT)")
			txnA, err := a.BeginTransaction(a.ctx)
			require.NoError(t, err)
			txnB, err := b.BeginTransaction(b.ctx)
			require.NoError(t, err)
			_, err = txnA.ExecuteUpdate(a.ctx, "INSERT INTO memory.main."+table+" VALUES (1)")
			require.NoError(t, err)
			require.NoError(t, txnB.Commit(b.ctx))
			require.Equal(t, "0", b.mustQuery(t, "SELECT count(*) FROM "+table))
			require.NoError(t, txnA.Rollback(a.ctx))
			require.Equal(t, "0", b.mustQuery(t, "SELECT count(*) FROM "+table))
		})
	}
}

// TestNoSessionReadOnly: the read-only instance follows the same rules.
func TestNoSessionReadOnly(t *testing.T) {
	const schema = "SELECT current_schema()"
	_, connect := pooledClients(t, 2)
	a, b := connect(readOnlyToken), connect(readOnlyToken)
	self := connect(sharedTestToken, auth.ReadOnlyHeader, "true")

	want := b.mustQuery(t, schema)
	txn, err := a.BeginTransaction(a.ctx)
	require.NoError(t, err)
	id, err := a.fetch(txn.Execute(a.ctx, txnID))
	require.NoError(t, err)
	again, err := a.fetch(txn.Execute(a.ctx, txnID))
	require.NoError(t, err)
	require.Equal(t, id, again, "the handle keeps the transaction")
	require.NotEqual(t, id, b.mustQuery(t, txnID), "another client is not in it")
	_, err = a.fetch(txn.Execute(a.ctx, "CREATE TABLE t (x INT)"))
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
	require.NoError(t, txn.Commit(a.ctx))

	require.Equal(t, want, b.mustQuery(t, schema))
	require.Equal(t, want, self.mustQuery(t, schema))
	require.NotEqual(t, b.mustQuery(t, txnID), b.mustQuery(t, txnID))
}

func stringRecord(v string) arrow.RecordBatch {
	b := array.NewRecordBuilder(memory.DefaultAllocator,
		arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.BinaryTypes.String}}, nil))
	defer b.Release()
	b.Field(0).(*array.StringBuilder).Append(v)
	return b.NewRecordBatch()
}

// ingest appends one row with value to table, creating it if needed.
func ingest(c *pooledClient, table, value string, txn []byte) error {
	rec := stringRecord(value)
	defer rec.Release()
	rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
	if err != nil {
		return err
	}
	defer rdr.Release()
	n, err := c.ExecuteIngest(c.ctx, rdr, &flightsql.ExecuteIngestOpts{
		TableDefinitionOptions: &flightsql.TableDefinitionOptions{
			IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
			IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
		},
		Table:         table,
		TransactionId: txn,
	})
	if err == nil && n != 1 {
		return fmt.Errorf("ingested %d rows, want 1", n)
	}
	return err
}

// mintedCookie returns the cookie the server offers to c, as a client would
// send it back.
func mintedCookie(t *testing.T, c *pooledClient) string {
	t.Helper()
	var header metadata.MD
	_, err := c.Execute(c.ctx, "SELECT 1", grpc.Header(&header))
	require.NoError(t, err)
	require.Len(t, header.Get("set-cookie"), 1)
	value, _, _ := strings.Cut(header.Get("set-cookie")[0], ";")
	return value
}
