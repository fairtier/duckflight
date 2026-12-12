//go:build duckdb_arrow

package server_test

import (
	"context"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// spellings is everything DuckDB accepts for keyword that isn't the keyword
// alone. The guards used to look at strings.Fields(query)[0], so each of these
// behaved differently from the bare statement.
func spellings(keyword string) []string {
	return []string{
		keyword,
		keyword + ";",
		strings.ToLower(keyword) + ";",
		"\n" + keyword + " ;\n",
		"/* app */ " + keyword,
		"-- app\n" + keyword,
		"/* a /* nested */ b */ " + keyword,
		keyword + " /* ; */",
	}
}

func fieldNames(fields []arrow.Field) []string {
	names := make([]string, 0, len(fields))
	for _, field := range fields {
		names = append(names, field.Name)
	}
	return names
}

type abortFixture struct {
	t              *testing.T
	client, verify *flightsql.Client
}

func newAbortFixture(t *testing.T, sessions bool) *abortFixture {
	t.Helper()
	client, verify := newMultiStatementClients(t, sessions, 4)
	return &abortFixture{t: t, client: client, verify: verify}
}

func (f *abortFixture) reset() {
	f.t.Helper()
	_, err := f.verify.ExecuteUpdate(context.Background(), "CREATE OR REPLACE TABLE a (i INT)")
	require.NoError(f.t, err)
}

func (f *abortFixture) rows() string {
	f.t.Helper()
	got, err := queryString(context.Background(), f.verify, "SELECT count(*) FROM a")
	require.NoError(f.t, err)
	return got
}

// aborted returns a Flight transaction holding one write, invalidated by a
// statement that references a missing table.
func (f *abortFixture) aborted() *flightsql.Txn {
	f.t.Helper()
	ctx := context.Background()
	f.reset()
	tx, err := f.client.BeginTransaction(ctx)
	require.NoError(f.t, err)
	_, err = tx.ExecuteUpdate(ctx, "INSERT INTO a VALUES (1)")
	require.NoError(f.t, err)
	_, err = tx.ExecuteUpdate(ctx, "INSERT INTO no_such_table VALUES (1)")
	require.Error(f.t, err)
	return tx
}

// runWays executes sql each way a statement reaches the server on a handle.
var runWays = map[string]func(context.Context, *flightsql.Client, *flightsql.Txn, string) error{
	"update": func(ctx context.Context, _ *flightsql.Client, tx *flightsql.Txn, sql string) error {
		_, err := tx.ExecuteUpdate(ctx, sql)
		return err
	},
	"doget": func(ctx context.Context, c *flightsql.Client, tx *flightsql.Txn, sql string) error {
		info, err := tx.Execute(ctx, sql)
		if err != nil {
			return err
		}
		_, err = drainString(ctx, c, info)
		return err
	},
	"prepared update": func(ctx context.Context, _ *flightsql.Client, tx *flightsql.Txn, sql string) error {
		st, err := tx.Prepare(ctx, sql)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close(ctx) }()
		_, err = st.ExecuteUpdate(ctx)
		return err
	},
	"prepared doget": func(ctx context.Context, c *flightsql.Client, tx *flightsql.Txn, sql string) error {
		st, err := tx.Prepare(ctx, sql)
		if err != nil {
			return err
		}
		defer func() { _ = st.Close(ctx) }()
		info, err := st.Execute(ctx)
		if err != nil {
			return err
		}
		_, err = drainString(ctx, c, info)
		return err
	},
}

func eachMode(t *testing.T, run func(*testing.T, *abortFixture)) {
	t.Run("pool", func(t *testing.T) { run(t, newAbortFixture(t, false)) })
	t.Run("session", func(t *testing.T) { run(t, newAbortFixture(t, true)) })
}

// TestSchemaProbeKeepsTransactionAlive is the regression test for the schema
// probe aborting the client's transaction. ADBC's DBAPI prepares every
// statement it runs, and DuckDB 2.0 parses `SELECT * FROM (ROLLBACK) AS t` as a
// table lookup: the catalog error invalidated the transaction, and the client's
// own ROLLBACK then failed with it.
func TestSchemaProbeKeepsTransactionAlive(t *testing.T) {
	ctx := context.Background()
	var nonQueries []string
	for _, keyword := range []string{
		"BEGIN", "START TRANSACTION", "COMMIT", "ROLLBACK", "ABORT", "END", "CHECKPOINT", "VACUUM",
		"RESET threads", "PRAGMA version", "PRAGMA show_tables", "DELETE FROM a",
	} {
		nonQueries = append(nonQueries, spellings(keyword)...)
	}
	queries := []string{"SELECT 1", "/* c */ SELECT 1", "-- c\nSELECT 1", "SELECT 1 /* ; */"}
	// No schema to report, but must not cost the transaction either: since
	// DuckDB 2.0.1 (duckdb/duckdb#27292) a probe that is a syntax error would.
	unwrappable := []string{
		"SELECT 1;", "SELECT 1 -- trailing comment", "INSERT INTO a VALUES (1); SELECT 1", "ROLLBACK; SELECT 1",
	}

	f := newAbortFixture(t, false)
	f.reset()
	tx, err := f.client.BeginTransaction(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()

	alive := func(query string) {
		t.Helper()
		_, err := tx.ExecuteUpdate(ctx, "INSERT INTO a VALUES (2)")
		require.NoError(t, err, "transaction did not survive %q", query)
	}
	for _, query := range nonQueries {
		st, err := tx.Prepare(ctx, query)
		require.NoError(t, err, query)
		assert.Nil(t, st.DatasetSchema(), query)
		require.NoError(t, st.Close(ctx), query)
		alive(query)

		_, err = tx.GetExecuteSchema(ctx, query)
		assert.Equal(t, codes.InvalidArgument, status.Code(err), "%q: %v", query, err)
		alive(query)
	}
	for _, query := range queries {
		st, err := tx.Prepare(ctx, query)
		require.NoError(t, err, query)
		assert.NotNil(t, st.DatasetSchema(), query)
		require.NoError(t, st.Close(ctx), query)
		alive(query)

		_, err = tx.GetExecuteSchema(ctx, query)
		assert.NoError(t, err, query)
		alive(query)
	}
	for _, query := range unwrappable {
		st, err := tx.Prepare(ctx, query)
		require.NoError(t, err, query)
		require.NoError(t, st.Close(ctx), query)
		alive(query)

		_, _ = tx.GetExecuteSchema(ctx, query)
		alive(query)
	}
}

// TestDynamicPivotHasSchema: PIVOT without an IN list expands to several
// statements, which is a type of its own rather than SELECT. Treating it as a
// non-query cost clients the schema it had on 1.5.
func TestDynamicPivotHasSchema(t *testing.T) {
	ctx := context.Background()
	f := newAbortFixture(t, false)
	_, err := f.verify.ExecuteUpdate(ctx, "CREATE TABLE p (k VARCHAR, v INT)")
	require.NoError(t, err)
	_, err = f.verify.ExecuteUpdate(ctx, "INSERT INTO p VALUES ('a', 1), ('b', 2)")
	require.NoError(t, err)

	for _, query := range []string{
		"PIVOT p ON k USING sum(v)",
		"/* c */ PIVOT p ON k USING sum(v)",
		"PIVOT p ON k IN ('a', 'b') USING sum(v)",
		"SELECT * FROM (PIVOT p ON k USING sum(v)) AS w",
	} {
		st, err := f.client.Prepare(ctx, query)
		require.NoError(t, err, query)
		if assert.NotNil(t, st.DatasetSchema(), query) {
			assert.ElementsMatch(t, []string{"a", "b"}, fieldNames(st.DatasetSchema().Fields()), query)
		}
		require.NoError(t, st.Close(ctx), query)

		schema, err := f.client.GetExecuteSchema(ctx, query)
		assert.NoError(t, err, query)
		assert.NotNil(t, schema, query)

		got, err := queryString(ctx, f.client, query)
		require.NoError(t, err, query)
		assert.Equal(t, "1,2", got, query)
	}
}

// TestAbortedTransactionRollsBack: a client must always be able to leave an
// invalidated transaction. The state probe used to treat the transaction error
// as its own failure, so ROLLBACK returned Internal and the connection stayed
// stuck.
func TestAbortedTransactionRollsBack(t *testing.T) {
	ctx := context.Background()
	eachMode(t, func(t *testing.T, f *abortFixture) {
		for way, run := range runWays {
			for _, keyword := range []string{"ROLLBACK", "ABORT"} {
				for _, sql := range spellings(keyword) {
					tx := f.aborted()
					assert.NoError(t, run(ctx, f.client, tx, sql), "%s %q", way, sql)
					assert.NoError(t, tx.Rollback(ctx), "%s %q", way, sql)
					assert.Equal(t, "0", f.rows(), "%s %q", way, sql)
				}
			}
		}

		tx := f.aborted()
		require.NoError(t, tx.Rollback(ctx))
		assert.Equal(t, "0", f.rows())
	})
}

// TestAbortedTransactionCommitIsNotSuccess: DuckDB accepts a COMMIT of an
// invalidated transaction without error and discards its writes. Reporting that
// as success would tell the client its data is durable when it is gone.
func TestAbortedTransactionCommitIsNotSuccess(t *testing.T) {
	ctx := context.Background()
	eachMode(t, func(t *testing.T, f *abortFixture) {
		tx := f.aborted()
		assert.Equal(t, codes.Aborted, status.Code(tx.Commit(ctx)))
		assert.Equal(t, "0", f.rows())

		for way, run := range runWays {
			for _, keyword := range []string{"COMMIT", "END"} {
				for _, sql := range spellings(keyword) {
					tx := f.aborted()
					err := run(ctx, f.client, tx, sql)
					assert.Equal(t, codes.Aborted, status.Code(err), "%s %q: %v", way, sql, err)
					assert.Equal(t, "0", f.rows(), "%s %q", way, sql)
					// The transaction is over, and a client cleaning up must not trip.
					assert.NoError(t, tx.Rollback(ctx), "%s %q", way, sql)

					// The connection is clean: a new transaction commits normally.
					next, err := f.client.BeginTransaction(ctx)
					require.NoError(t, err)
					_, err = next.ExecuteUpdate(ctx, "INSERT INTO a VALUES (5)")
					require.NoError(t, err)
					require.NoError(t, next.Commit(ctx))
					assert.Equal(t, "1", f.rows(), "%s %q", way, sql)
				}
			}
		}
	})
}

// TestRawSQLCommitOfAbortedTransaction is the same guard with no Flight handle
// involved, as a dialect issuing its own BEGIN and COMMIT does.
func TestRawSQLCommitOfAbortedTransaction(t *testing.T) {
	ctx := context.Background()
	f := newAbortFixture(t, true)
	for _, keyword := range []string{"COMMIT", "END"} {
		for _, sql := range spellings(keyword) {
			f.reset()
			_, err := f.client.ExecuteUpdate(ctx, "BEGIN")
			require.NoError(t, err)
			_, err = f.client.ExecuteUpdate(ctx, "INSERT INTO a VALUES (1)")
			require.NoError(t, err)
			_, err = f.client.ExecuteUpdate(ctx, "INSERT INTO no_such_table VALUES (1)")
			require.Error(t, err)

			_, err = f.client.ExecuteUpdate(ctx, sql)
			assert.Equal(t, codes.Aborted, status.Code(err), "%q: %v", sql, err)
			assert.Equal(t, "0", f.rows(), sql)

			// The session is back in autocommit.
			_, err = f.client.ExecuteUpdate(ctx, "INSERT INTO a VALUES (2)")
			require.NoError(t, err, sql)
			assert.Equal(t, "1", f.rows(), sql)
		}
	}
}

// TestBeginOnAbortedTransactionIsRefused: skipping it as redundant would answer
// OK to a client that then writes into a dead transaction.
func TestBeginOnAbortedTransactionIsRefused(t *testing.T) {
	ctx := context.Background()
	eachMode(t, func(t *testing.T, f *abortFixture) {
		for way, run := range runWays {
			for _, keyword := range []string{"BEGIN", "START TRANSACTION"} {
				for _, sql := range spellings(keyword) {
					tx := f.aborted()
					err := run(ctx, f.client, tx, sql)
					assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%s %q: %v", way, sql, err)
					assert.NoError(t, tx.Rollback(ctx), "%s %q", way, sql)
				}
			}
		}
	})
}

// TestScriptOnAbortedTransactionIsRefused: a script can hide a COMMIT from the
// guard, and DuckDB would discard the writes and report success.
func TestScriptOnAbortedTransactionIsRefused(t *testing.T) {
	ctx := context.Background()
	eachMode(t, func(t *testing.T, f *abortFixture) {
		for way, run := range runWays {
			for _, sql := range []string{
				"COMMIT; SELECT 1", "SELECT 1; COMMIT", "/* c */ COMMIT; SELECT 1", "ROLLBACK; SELECT 1", "BEGIN; COMMIT",
			} {
				tx := f.aborted()
				err := run(ctx, f.client, tx, sql)
				assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%s %q: %v", way, sql, err)
				// Refused without touching it: the transaction is still aborted.
				_, err = tx.ExecuteUpdate(ctx, "INSERT INTO a VALUES (2)")
				assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%s %q: %v", way, sql, err)
				assert.Equal(t, codes.Aborted, status.Code(tx.Commit(ctx)), "%s %q", way, sql)
				assert.Equal(t, "0", f.rows(), "%s %q", way, sql)
			}
		}
	})
}

// TestHandlesOfRolledBackTransaction: once the server has rolled a transaction
// back, every handle that was part of it has to say so. They used to read the
// connection's state, find no transaction, and answer OK.
func TestHandlesOfRolledBackTransaction(t *testing.T) {
	ctx := context.Background()

	t.Run("second handle commit", func(t *testing.T) {
		f := newAbortFixture(t, true)
		f.reset()
		h1, err := f.client.BeginTransaction(ctx)
		require.NoError(t, err)
		h2, err := f.client.BeginTransaction(ctx) // attaches to h1's transaction
		require.NoError(t, err)
		_, err = h2.ExecuteUpdate(ctx, "INSERT INTO a VALUES (1)")
		require.NoError(t, err)
		_, err = h2.ExecuteUpdate(ctx, "INSERT INTO no_such_table VALUES (1)")
		require.Error(t, err)

		assert.Equal(t, codes.Aborted, status.Code(h1.Commit(ctx)))
		assert.Equal(t, codes.Aborted, status.Code(h2.Commit(ctx)))
		assert.Equal(t, "0", f.rows())
	})

	t.Run("second handle commit after a rollback", func(t *testing.T) {
		f := newAbortFixture(t, true)
		f.reset()
		h1, err := f.client.BeginTransaction(ctx)
		require.NoError(t, err)
		h2, err := f.client.BeginTransaction(ctx)
		require.NoError(t, err)
		_, err = h2.ExecuteUpdate(ctx, "INSERT INTO a VALUES (1)")
		require.NoError(t, err)
		_, err = h2.ExecuteUpdate(ctx, "INSERT INTO no_such_table VALUES (1)")
		require.Error(t, err)

		assert.NoError(t, h1.Rollback(ctx))
		assert.Equal(t, codes.Aborted, status.Code(h2.Commit(ctx)))
		assert.Equal(t, "0", f.rows())
	})

	eachMode(t, func(t *testing.T, f *abortFixture) {
		for way, run := range runWays {
			for _, sql := range spellings("COMMIT") {
				tx := f.aborted()
				require.Equal(t, codes.Aborted, status.Code(run(ctx, f.client, tx, sql)), "%s %q", way, sql)
				assert.Equal(t, codes.Aborted, status.Code(tx.Commit(ctx)), "%s %q then Flight commit", way, sql)
			}
		}

		// The handle must not silently autocommit, then roll back nothing.
		for way, run := range runWays {
			tx := f.aborted()
			_, err := tx.ExecuteUpdate(ctx, "COMMIT;")
			require.Equal(t, codes.Aborted, status.Code(err))

			err = run(ctx, f.client, tx, "INSERT INTO a VALUES (42)")
			assert.Equal(t, codes.Aborted, status.Code(err), "%s: %v", way, err)
			assert.NoError(t, tx.Rollback(ctx), way)
			assert.Equal(t, "0", f.rows(), way)
		}
	})

	// A dead handle must not reach the transaction the client started next.
	t.Run("rollback spares a newer transaction", func(t *testing.T) {
		f := newAbortFixture(t, true)
		tx := f.aborted()
		_, err := tx.ExecuteUpdate(ctx, "COMMIT")
		require.Equal(t, codes.Aborted, status.Code(err))

		next, err := f.client.BeginTransaction(ctx)
		require.NoError(t, err)
		_, err = next.ExecuteUpdate(ctx, "INSERT INTO a VALUES (7)")
		require.NoError(t, err)

		assert.NoError(t, tx.Rollback(ctx))
		require.NoError(t, next.Commit(ctx))
		assert.Equal(t, "1", f.rows())
	})

	// A client's own SQL ROLLBACK is not the server's doing: dialects issue it
	// around a handle they go on using.
	t.Run("sql rollback leaves the handle usable", func(t *testing.T) {
		f := newAbortFixture(t, true)
		tx := f.aborted()
		_, err := tx.ExecuteUpdate(ctx, "ROLLBACK")
		require.NoError(t, err)
		_, err = tx.ExecuteUpdate(ctx, "INSERT INTO a VALUES (3)")
		require.NoError(t, err)
		require.NoError(t, tx.Rollback(ctx))
	})
}

// TestAbortedStateErrorCode: a statement refused because of the aborted state
// gets one code however it arrived. A statement's own failure, and a failure at
// commit that leaves no transaction behind, keep theirs.
func TestAbortedStateErrorCode(t *testing.T) {
	ctx := context.Background()
	eachMode(t, func(t *testing.T, f *abortFixture) {
		for way, run := range runWays {
			tx := f.aborted()
			err := run(ctx, f.client, tx, "INSERT INTO a VALUES (2)")
			assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%s: %v", way, err)
			err = run(ctx, f.client, tx, "SELECT 1")
			assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%s: %v", way, err)
			assert.Contains(t, err.Error(), "aborted", way)
			require.NoError(t, tx.Rollback(ctx))
		}

		tx := f.aborted()
		_, err := tx.GetExecuteSchema(ctx, "SELECT 1")
		assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
		require.NoError(t, tx.Rollback(ctx))
	})

	f := newAbortFixture(t, false)
	_, err := f.verify.ExecuteUpdate(ctx, "CREATE TABLE pk (i INT PRIMARY KEY)")
	require.NoError(t, err)
	t1, err := f.client.BeginTransaction(ctx)
	require.NoError(t, err)
	t2, err := f.client.BeginTransaction(ctx)
	require.NoError(t, err)
	_, err = t1.ExecuteUpdate(ctx, "INSERT INTO pk VALUES (1)")
	require.NoError(t, err)
	_, err = t2.ExecuteUpdate(ctx, "INSERT INTO pk VALUES (1)")
	require.NoError(t, err)
	require.NoError(t, t1.Commit(ctx))
	assert.Equal(t, codes.Internal, status.Code(t2.Commit(ctx)))
}

// TestSyntaxErrorInvalidatesTransaction pins that since DuckDB 2.0.1 a syntax
// error invalidates the transaction like any other error (duckdb/duckdb#27292),
// as the docs say. 2.0.0 left the transaction alive.
func TestSyntaxErrorInvalidatesTransaction(t *testing.T) {
	ctx := context.Background()
	f := newAbortFixture(t, false)
	f.reset()
	tx, err := f.client.BeginTransaction(ctx)
	require.NoError(t, err)
	_, err = tx.ExecuteUpdate(ctx, "INSERT INTO a VALUES (1)")
	require.NoError(t, err)
	_, err = tx.ExecuteUpdate(ctx, "SELEC 1")
	require.Error(t, err)
	_, err = tx.ExecuteUpdate(ctx, "INSERT INTO a VALUES (2)")
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	assert.Equal(t, codes.Aborted, status.Code(tx.Commit(ctx)))
	assert.Equal(t, "0", f.rows())
}
