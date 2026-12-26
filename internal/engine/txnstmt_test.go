//go:build duckdb_arrow

package engine

import (
	"context"
	"strings"
	"testing"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/fairtier/duckflight/internal/config"
)

// TestIsTransactionStatement verifies that DuckDB's parser correctly classifies
// transaction-control statements (used by [server.isRedundantTxnCollision] to
// avoid substring matching on SQL or error messages).
func TestIsTransactionStatement(t *testing.T) {
	eng, err := NewEngine(&config.Config{MemoryLimit: "256MB", MaxThreads: 1, PoolSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()

	ac, err := eng.Pool.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Pool.Release(ac)

	cases := []struct {
		query string
		want  bool
	}{
		{"BEGIN", true},
		{"BEGIN TRANSACTION", true},
		{"COMMIT", true},
		{"ROLLBACK", true},
		{"ABORT", true},
		{"START TRANSACTION", true},
		{"SELECT 1", false},
		{"CREATE TABLE x (id INT)", false},
		{"", false},
		{"NOT VALID SQL", false},
	}
	for _, tc := range cases {
		t.Run(tc.query, func(t *testing.T) {
			got := ac.IsTransactionStatement(context.Background(), tc.query)
			if got != tc.want {
				t.Errorf("IsTransactionStatement(%q) = %v, want %v", tc.query, got, tc.want)
			}
		})
	}
}

func TestTransactionState(t *testing.T) {
	ctx := context.Background()
	eng, err := NewEngine(&config.Config{MemoryLimit: "256MB", MaxThreads: 1, PoolSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()
	ac, err := eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Pool.Release(ac)

	want := func(step string, expected TxnState) {
		t.Helper()
		got, err := ac.TransactionState(ctx)
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if got != expected {
			t.Errorf("%s: state = %v, want %v", step, got, expected)
		}
	}
	exec := func(query string) {
		t.Helper()
		if _, err := ac.ExecContext(ctx, query); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}

	want("autocommit", TxnStateNone)
	exec("BEGIN")
	want("after BEGIN", TxnStateActive)
	if _, err := ac.ExecContext(ctx, "SELECT CAST('x' AS INT)"); err == nil {
		t.Fatal("expected a conversion error")
	}
	want("after a failed statement", TxnStateAborted)
	exec("ROLLBACK")
	want("after ROLLBACK", TxnStateNone)
}

func TestHasProbeableSchema(t *testing.T) {
	ctx := context.Background()
	eng, err := NewEngine(&config.Config{MemoryLimit: "256MB", MaxThreads: 1, PoolSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()
	ac, err := eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Pool.Release(ac)

	if _, err := ac.ExecContext(ctx, "CREATE TABLE probe_t (i INT)"); err != nil {
		t.Fatal(err)
	}
	for query, want := range map[string]bool{
		"SELECT 1":                         true,
		"FROM probe_t":                     true,
		"VALUES (1)":                       true,
		"SHOW TABLES":                      true,
		"DESCRIBE probe_t":                 true,
		"SELECT * FROM no_such":            true, // the probe reports the bind error
		"pragma show_tables":               false,
		"/* c */ PRAGMA version":           false,
		"-- c\nPRAGMA version":             false,
		"PRAGMA version /* ; */":           false,
		"ROLLBACK /* ; */":                 false,
		"VACUUM /* ; */":                   false,
		"/* c */ VACUUM":                   false,
		"/* a /* b */ c */ PRAGMA version": false,
		"/* a /* b */ c */ SELECT 1":       true,
		"PIVOT probe_t ON i":               true, // dynamic: expands to several statements
		"/* c */ SELECT 1":                 true,
		"-- c\nSELECT 1":                   true,
		"SELECT ';'":                       true,
		"BEGIN":                            false,
		"ROLLBACK":                         false,
		"COMMIT":                           false,
		"VACUUM":                           false,
		"CHECKPOINT":                       false,
		"RESET threads":                    false,
		"DELETE FROM probe_t":              false,
		"CREATE TABLE u (i INT)":           false,
		// Typed SELECT or MULTI, but the wrapper would be a syntax error.
		"SELECT 1;":            false,
		"SELECT 1 -- trailing": false,
		"INSERT INTO probe_t VALUES (1); SELECT 1": false,
		"SELECT 1; SELECT 2":                       false,
	} {
		if got := ac.HasProbeableSchema(ctx, query); got != want {
			t.Errorf("HasProbeableSchema(%q) = %v, want %v", query, got, want)
		}
		// Asking must not cost an open transaction, which since 2.0.1 any
		// error invalidates. A query that can't be prepared is the exception:
		// classifying it fails the way running it would.
		if query == "SELECT * FROM no_such" {
			continue
		}
		if _, err := ac.ExecContext(ctx, "BEGIN"); err != nil {
			t.Fatal(err)
		}
		ac.HasProbeableSchema(ctx, query)
		if state, err := ac.TransactionState(ctx); err != nil || state != TxnStateActive {
			t.Errorf("HasProbeableSchema(%q) in a transaction left it %v, %v", query, state, err)
		}
		if _, err := ac.ExecContext(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
	}

	// Asking must not execute: duckdb-go's prepare runs all but the last
	// statement of multi-statement SQL.
	ac.HasProbeableSchema(ctx, "INSERT INTO probe_t VALUES (1); SELECT 1")
	rdr, err := ac.Arrow.QueryContext(ctx, "SELECT i FROM probe_t")
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Release()
	for rdr.Next() {
		if n := rdr.RecordBatch().NumRows(); n != 0 {
			t.Errorf("HasProbeableSchema executed the statement: %d rows", n)
		}
	}
}

// TestClassifyStatementDoesNotExecute: classifying multi-statement SQL must not
// run any of it, and must assume it leaves state behind, since DuckDB can only
// describe statements it was willing to prepare one at a time.
func TestClassifyStatementDoesNotExecute(t *testing.T) {
	ctx := context.Background()
	eng, err := NewEngine(&config.Config{MemoryLimit: "256MB", MaxThreads: 1, PoolSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()
	ac, err := eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Pool.Release(ac)

	if _, err := ac.ExecContext(ctx, "CREATE TABLE classify_t (i INT)"); err != nil {
		t.Fatal(err)
	}
	ac.dirty.Store(false)

	for _, query := range []string{
		"INSERT INTO classify_t VALUES (1); SELECT 1",
		"INSERT INTO classify_t VALUES (1); COMMIT",
		"BEGIN; INSERT INTO classify_t VALUES (1)",
	} {
		ac.dirty.Store(false)
		intent, stmtType := ac.ClassifyStatement(ctx, query)
		if intent != TxnIntentNone {
			t.Errorf("%q: intent = %v, want none: a script's transaction control runs as written", query, intent)
		}
		if stmtType != duckdb.STATEMENT_TYPE_MULTI {
			t.Errorf("%q: type = %v, want MULTI", query, stmtType)
		}
		if !ac.IsDirty() {
			t.Errorf("%q: not marked dirty", query)
		}
	}

	rdr, err := ac.Arrow.QueryContext(ctx, "SELECT i FROM classify_t")
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Release()
	for rdr.Next() {
		if n := rdr.RecordBatch().NumRows(); n != 0 {
			t.Errorf("classification executed the statements: %d rows", n)
		}
	}
	if state, err := ac.TransactionState(ctx); err != nil || state != TxnStateNone {
		t.Errorf("classification opened a transaction: %v, %v", state, err)
	}

	// Single statements keep their real classification, and don't get dirty for
	// a semicolon or a literal.
	ac.dirty.Store(false)
	for _, query := range []string{"SELECT 1;", "INSERT INTO classify_t VALUES (1); -- done", "SELECT ';'"} {
		if _, stmtType := ac.ClassifyStatement(ctx, query); stmtType == duckdb.STATEMENT_TYPE_MULTI {
			t.Errorf("%q: classified as MULTI", query)
		}
		if ac.IsDirty() {
			t.Errorf("%q: marked dirty", query)
		}
	}
}

// TestTxnIntentSpellings: the direction must survive everything DuckDB's parser
// accepts in front of the keyword. A COMMIT that read as anything else used to
// slip past the aborted-transaction guard and report success with no data.
func TestTxnIntentSpellings(t *testing.T) {
	ctx := context.Background()
	eng, err := NewEngine(&config.Config{MemoryLimit: "256MB", MaxThreads: 1, PoolSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()
	ac, err := eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Pool.Release(ac)

	for want, keywords := range map[TxnIntent][]string{
		TxnIntentBegin:    {"BEGIN", "START TRANSACTION", "BEGIN TRANSACTION"},
		TxnIntentCommit:   {"COMMIT", "END", "COMMIT TRANSACTION"},
		TxnIntentRollback: {"ROLLBACK", "ABORT", "ROLLBACK TRANSACTION"},
	} {
		for _, keyword := range keywords {
			for _, query := range []string{
				keyword,
				strings.ToLower(keyword),
				keyword + ";",
				keyword + " ;\n",
				"  " + keyword + "  ",
				"\n\t" + keyword,
				";" + keyword,
				"\u00a0" + keyword,
				"\ufeff" + keyword,
				"\u200b" + keyword,
				"\u3000" + keyword,
				"/* a /* nested */ b */ " + keyword,
				"/* app */ " + keyword,
				"/* app */" + keyword,
				"/* one */ /* two */ " + keyword,
				"/* multi\nline */\n" + keyword,
				"-- app\n" + keyword,
				"-- app\r\n" + keyword,
				"-- one\n-- two\n" + keyword,
				"/* app */ -- app\n" + keyword + " -- trailing",
				keyword + " /* ; */",
			} {
				got := ac.ClassifyTxnStatement(ctx, query)
				if got == TxnIntentNone {
					t.Errorf("%q: DuckDB does not type it as transaction control; drop the spelling", query)
				} else if got != want {
					t.Errorf("%q: intent = %v, want %v", query, got, want)
				}
			}
		}
	}
}

// TestInvalidationPolicy pins what the comments and docs say about DuckDB's
// behavior, so the next bump finds out if it moves.
func TestInvalidationPolicy(t *testing.T) {
	ctx := context.Background()
	// The policy is a SET, which only an unrestricted instance takes.
	eng, err := NewEngine(&config.Config{MemoryLimit: "256MB", MaxThreads: 1, PoolSize: 1, Unrestricted: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()
	ac, err := eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Pool.Release(ac)

	after := func(query string) TxnState {
		t.Helper()
		if _, err := ac.ExecContext(ctx, "BEGIN"); err != nil {
			t.Fatal(err)
		}
		if _, err := ac.ExecContext(ctx, query); err == nil {
			t.Fatalf("%q: expected an error", query)
		}
		state, err := ac.TransactionState(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ac.ExecContext(ctx, "ROLLBACK"); err != nil {
			t.Fatal(err)
		}
		return state
	}
	check := func(policy string, want map[string]TxnState) {
		t.Helper()
		for query, state := range want {
			if got := after(query); got != state {
				t.Errorf("%s: after %q: state = %v, want %v", policy, query, got, state)
			}
		}
	}
	const (
		syntax     = "SELEC 1"
		catalog    = "SELECT * FROM no_such_table"
		binder     = "SELECT no_such_column"
		conversion = "SELECT CAST('x' AS INT)"
	)

	// 2.0.1 (duckdb/duckdb#27292): a syntax error invalidates too.
	check("default", map[string]TxnState{
		syntax: TxnStateAborted, catalog: TxnStateAborted, binder: TxnStateAborted, conversion: TxnStateAborted,
	})

	if _, err := ac.ExecContext(ctx, "SET default_transaction_invalidation_policy = 'STANDARD_POLICY'"); err != nil {
		t.Fatal(err)
	}
	check("STANDARD_POLICY", map[string]TxnState{
		syntax: TxnStateAborted, catalog: TxnStateAborted, binder: TxnStateAborted, conversion: TxnStateAborted,
	})

	if _, err := ac.ExecContext(ctx, "SET default_transaction_invalidation_policy = 'SYNTACTIC_ERRORS_DO_NOT_INVALIDATE'"); err != nil {
		t.Fatal(err)
	}
	check("SYNTACTIC_ERRORS_DO_NOT_INVALIDATE", map[string]TxnState{
		syntax: TxnStateActive, catalog: TxnStateActive, binder: TxnStateActive, conversion: TxnStateAborted,
	})

	if _, err := ac.ExecContext(ctx, "SET default_transaction_invalidation_policy = 'NO_ERRORS_INVALIDATE_TRANSACTION'"); err == nil {
		t.Error("NO_ERRORS_INVALIDATE_TRANSACTION was accepted")
	}
}
