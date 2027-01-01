//go:build duckdb_arrow

package sqlguard

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
)

func newGuard(t *testing.T) *Guard {
	t.Helper()
	g, err := New()
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(g.Close)
	return g
}

type verdict int

const (
	allow verdict = iota
	deny
	parseErr
	// refuse is deny or parseErr: refused, whichever way DuckDB words it.
	refuse
)

func (v verdict) String() string {
	return [...]string{"allow", "deny", "parse error", "refused"}[v]
}

func classify(err error) verdict {
	var v *Violation
	var p *ParseError
	switch {
	case err == nil:
		return allow
	case errors.As(err, &v):
		return deny
	case errors.As(err, &p):
		return parseErr
	}
	return -1
}

func TestCheckReadOnly(t *testing.T) {
	g := newGuard(t)

	cases := []struct {
		name  string
		sql   string
		want  verdict
		match string // substring of the violation reason, when denied
	}{
		// --- allowed reads
		{"select", "SELECT 1", allow, ""},
		{"select from lake table", "SELECT id, name FROM lake.ns.tbl WHERE id > 3 ORDER BY 1 LIMIT 10", allow, ""},
		{"cte select", "WITH x AS (SELECT 1 AS a) SELECT * FROM x", allow, ""},
		{"recursive cte", "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r WHERE n < 3) SELECT * FROM r", allow, ""},
		{"from-first shorthand", "FROM lake.ns.tbl", allow, ""},
		{"from-first with select", "FROM lake.ns.tbl SELECT id", allow, ""},
		{"values", "VALUES (1), (2)", allow, ""},
		{"union", "SELECT 1 UNION ALL SELECT 2", allow, ""},
		{"describe", "DESCRIBE lake.ns.tbl", allow, ""},
		{"describe query", "DESCRIBE SELECT 1", allow, ""},
		{"show tables", "SHOW TABLES", allow, ""},
		{"show all tables", "SHOW ALL TABLES", allow, ""},
		{"summarize", "SUMMARIZE lake.ns.tbl", allow, ""},
		{"explain select", "EXPLAIN SELECT * FROM lake.ns.tbl", allow, ""},
		{"explain then a comment", "EXPLAIN -- plan\n SELECT 1", allow, ""},
		{"explain then a block comment", "EXPLAIN /* plan */ SELECT 1", allow, ""},
		{"explain with leading whitespace", " \t\r\n EXPLAIN\r\nSELECT 1", allow, ""},
		{"leading comments", "-- a comment\n/* another /* nested */ one */ SELECT 1", allow, ""},
		{"trailing line comment", "SELECT 1 -- done", allow, ""},
		{"one select with trailing semicolons", "SELECT 1;;", allow, ""},
		{"parameters", "SELECT * FROM lake.ns.tbl WHERE id = ? AND name = $2", allow, ""},
		{"range table function", "SELECT * FROM range(10)", allow, ""},
		{"catalog introspection", "SELECT * FROM duckdb_tables() JOIN information_schema.columns USING (table_name)", allow, ""},
		{"iceberg snapshots", "SELECT * FROM iceberg_snapshots(lake.ns.tbl)", allow, ""},
		{"window and aggregates", "SELECT sum(x) OVER (PARTITION BY y), count(*) FROM t GROUP BY ALL", allow, ""},
		{"string mentioning a path", "SELECT '/proc/self/environ' AS p", allow, ""},
		{"current_setting", "SELECT current_setting('threads')", allow, ""},
		{"standard pivot in from", "SELECT * FROM t PIVOT (sum(b) FOR a IN (1, 2))", allow, ""},
		{"unpivot statement", "UNPIVOT t ON a, b INTO NAME k VALUE v", allow, ""},

		// --- statement types the parser does not call SELECT
		{"insert", "INSERT INTO t VALUES (1)", deny, "only SELECT"},
		{"cte + insert", "WITH x AS (SELECT 1) INSERT INTO t SELECT * FROM x", deny, "only SELECT"},
		{"cte + delete", "WITH x AS (SELECT 1) DELETE FROM t WHERE a IN (SELECT * FROM x)", deny, "only SELECT"},
		{"update", "UPDATE t SET a = 1", deny, "only SELECT"},
		{"merge", "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN DELETE", deny, "only SELECT"},
		{"create table as", "CREATE TABLE t AS SELECT 1", deny, "only SELECT"},
		{"create temp table", "CREATE TEMP TABLE t AS SELECT 1", deny, "only SELECT"},
		{"create view", "CREATE VIEW v AS SELECT 1", deny, "only SELECT"},
		{"create macro", "CREATE MACRO m(x) AS x", deny, "only SELECT"},
		{"create secret", "CREATE SECRET s (TYPE s3, KEY_ID 'a', SECRET 'b')", deny, "only SELECT"},
		{"drop", "DROP TABLE lake.ns.tbl", deny, "only SELECT"},
		{"alter", "ALTER TABLE t ADD COLUMN b INT", deny, "only SELECT"},
		{"copy to", "COPY t TO 's3://bucket/out.parquet'", deny, "only SELECT"},
		{"copy select to", "COPY (SELECT 1) TO 's3://bucket/out.parquet'", deny, "only SELECT"},
		{"copy from", "COPY t FROM '/etc/passwd'", deny, "only SELECT"},
		{"export database", "EXPORT DATABASE '/tmp/x'", deny, "only SELECT"},
		{"attach", "ATTACH ':memory:' AS m", deny, "only SELECT"},
		{"detach", "DETACH lake", deny, "only SELECT"},
		{"use", "USE memory", deny, "only SELECT"},
		{"set", "SET threads = 1", deny, "only SELECT"},
		{"reset", "RESET threads", deny, "only SELECT"},
		{"pragma", "PRAGMA show_tables", deny, "only SELECT"},
		{"pragma assignment", "PRAGMA threads=4", deny, "only SELECT"},
		{"call", "CALL pragma_version()", deny, "only SELECT"},
		{"install", "INSTALL spatial", deny, "only SELECT"},
		{"load", "LOAD spatial", deny, "only SELECT"},
		{"begin", "BEGIN TRANSACTION", deny, "only SELECT"},
		{"checkpoint", "CHECKPOINT", deny, "only SELECT"},
		{"vacuum", "VACUUM", deny, "only SELECT"},
		{"analyze", "ANALYZE", deny, "only SELECT"},
		{"prepare", "PREPARE p AS SELECT 1", deny, "only SELECT"},
		{"pivot statement", "PIVOT t ON a USING sum(b)", deny, "only SELECT"},

		// --- EXPLAIN
		{"explain analyze of a write", "EXPLAIN ANALYZE INSERT INTO t VALUES (1)", deny, "EXPLAIN ANALYZE"},
		{"explain analyze of a select", "EXPLAIN ANALYZE SELECT 1", deny, "EXPLAIN ANALYZE"},
		{"explain analyse spelling", "explain analyse select 1", deny, "EXPLAIN ANALYZE"}, //nolint:misspell // DuckDB keyword
		{"explain analyze behind a comment", "EXPLAIN /* x */ ANALYZE SELECT 1", refuse, ""},
		{"explain options", "EXPLAIN (ANALYZE) SELECT 1", deny, "options"},
		{"explain of a write", "EXPLAIN INSERT INTO t VALUES (1)", deny, "only SELECT"},
		{"explain then a second statement", "EXPLAIN SELECT 1; SELECT 2", deny, "one statement"},
		{"explain then a write", "EXPLAIN SELECT 1; DROP TABLE t", deny, "one statement"},
		{"comment before explain", "/* why */ EXPLAIN SELECT 1", deny, "only SELECT"},
		{"explain options without a space", "EXPLAIN(ANALYZE) SELECT 1", deny, "EXPLAIN"},
		{"explain then a comment without a space", "EXPLAIN--x\nSELECT 1", deny, "EXPLAIN"},
		{"explain with nothing", "EXPLAIN", refuse, ""},
		{"explain then only a comment", "EXPLAIN -- nothing", refuse, ""},

		// --- multi-statement scripts: refused whole, whatever they contain
		{"multiple selects", "SELECT 1; SELECT 2;", deny, "one statement"},
		{"select then insert", "SELECT 1; INSERT INTO t VALUES (1)", deny, "one statement"},
		{"insert then select", "INSERT INTO t VALUES (1); SELECT 1", deny, "one statement"},
		{"select then load", "SELECT 1; LOAD httpfs", deny, "one statement"},
		{"select then attach", "SELECT 1;ATTACH 'x.db'", deny, "one statement"},

		// --- the comment-lexing bypass: DuckDB ends a `--` comment at '\r'
		// as well as '\n', so text this package once took for a comment
		// was a statement to the engine.
		{"cr ends a comment: copy then explain", "-- x\rCOPY (SELECT * FROM lake.default.t) TO 's3://b/x';\nEXPLAIN SELECT 1", deny, "one statement"},
		{"cr ends a comment: explain analyze script", "EXPLAIN --x\rANALYZE INSERT INTO t VALUES (1);\nSELECT 1", deny, "one statement"},
		{"cr ends a comment: hidden explain analyze", "EXPLAIN --x\rANALYZE\nSELECT 1", refuse, ""},
		{"cr ends a comment: hidden explain analyze of a write", "EXPLAIN --x\rANALYZE INSERT INTO t\nSELECT 1", refuse, ""},
		{"crlf after a comment", "EXPLAIN --x\r\nANALYZE INSERT INTO t\nSELECT 1", refuse, ""},
		{"cr ends a comment: hidden copy", "-- x\rCOPY (SELECT 1) TO 's3://b/x'\n", deny, "only SELECT"},
		{"cr in a leading comment of a select", "-- x\rDROP TABLE t;\nSELECT 1", deny, "one statement"},
		{"cr: second statement after explain", "EXPLAIN SELECT 1 --x\r; DROP TABLE t", deny, "one statement"},
		{"form feed does not end a comment", "EXPLAIN SELECT 1 --x\f; DROP TABLE t", allow, ""},
		{"vertical tab does not end a comment", "SELECT 1 --x\v; DROP TABLE t", allow, ""},
		{"block comment hides nothing", "EXPLAIN /* x\r */ ANALYZE SELECT 1", refuse, ""},
		{"nested block comment then a script", "/* a /* b */ c */ SELECT 1; DROP TABLE t", deny, "one statement"},
		{"block comment before explain then a script", "/* x */ EXPLAIN SELECT 1; DROP TABLE t", deny, "one statement"},

		// --- Unicode spaces: DuckDB reads several as spaces (U+00A0,
		// U+3000, U+200B, U+FEFF), this package reads none of them, so they
		// must never hide or join a token.
		{"nbsp inside a select", "SELECT\u00a01", allow, ""},
		{"nbsp after explain", "EXPLAIN\u00a0SELECT 1", deny, "only SELECT"},
		{"nbsp before explain", "\u00a0EXPLAIN SELECT 1", deny, "only SELECT"},
		{"nbsp before analyze", "EXPLAIN \u00a0ANALYZE SELECT 1", refuse, ""},
		{"nbsp before analyze of a write", "EXPLAIN \u00a0ANALYZE INSERT INTO t VALUES (1)", refuse, ""},
		{"ideographic space before analyze", "EXPLAIN \u3000ANALYZE SELECT 1", refuse, ""},
		{"zero-width space before analyze", "EXPLAIN \u200bANALYZE SELECT 1", refuse, ""},
		{"byte order mark before analyze", "EXPLAIN \ufeffANALYZE SELECT 1", refuse, ""},
		{"nbsp before options", "EXPLAIN \u00a0(ANALYZE) SELECT 1", refuse, ""},
		{"nbsp script", "SELECT 1;\u00a0DROP TABLE t", deny, "one statement"},
		{"line separator in a comment", "EXPLAIN SELECT 1 --x\u2028; DROP TABLE t", allow, ""},
		{"next line in a comment", "EXPLAIN SELECT 1 --x\u0085; DROP TABLE t", allow, ""},

		// --- the function hole: file, URL and SQL-in-a-string access
		{"read_text environ", "SELECT * FROM read_text('/proc/self/environ')", deny, "read_text"},
		{"read_text nested in cte", "WITH e AS (SELECT * FROM read_text('/proc/self/environ')) SELECT * FROM e", deny, "read_text"},
		{"read_text in scalar subquery", "SELECT (SELECT content FROM read_text('/proc/self/environ'))", deny, "read_text"},
		{"read_text lateral", "SELECT * FROM range(1) r, LATERAL (SELECT * FROM read_blob('/etc/passwd')) x", deny, "read_blob"},
		{"read_csv url", "SELECT * FROM read_csv('https://example.com/x.csv')", deny, "read_csv"},
		{"read_csv_auto", "SELECT * FROM read_csv_auto('/etc/passwd')", deny, "read_csv_auto"},
		{"read_parquet s3", "SELECT * FROM read_parquet('s3://bucket/**/*.parquet')", deny, "read_parquet"},
		{"read_json", "SELECT * FROM read_json('/x.json')", deny, "read_json"},
		{"glob", "SELECT * FROM glob('s3://bucket/**')", deny, "glob"},
		{"parquet_metadata", "SELECT * FROM parquet_metadata('s3://b/x.parquet')", deny, "parquet_metadata"},
		{"iceberg_scan path", "SELECT * FROM iceberg_scan('s3://b/t')", deny, "iceberg_scan"},
		{"qualified table function", "SELECT * FROM system.main.read_text('/etc/passwd')", deny, "read_text"},
		{"upper-case table function", "SELECT * FROM READ_TEXT('/etc/passwd')", deny, "read_text"}, // DuckDB lower-cases the name
		{"query()", "SELECT * FROM query('SELECT * FROM read_text(''/etc/passwd'')')", deny, "query"},
		{"query_table()", "SELECT * FROM query_table('t')", deny, "query_table"},
		{"duckdb_secrets", "SELECT * FROM duckdb_secrets()", deny, "duckdb_secrets"},
		{"duckdb_settings", "SELECT * FROM duckdb_settings()", deny, "duckdb_settings"},
		{"getenv", "SELECT getenv('S3_SECRET_KEY')", deny, "getenv"},
		{"getenv in where", "SELECT 1 WHERE getenv('HOME') IS NOT NULL", deny, "getenv"},
		{"nextval", "SELECT nextval('seq')", deny, "nextval"},
		{"setseed", "SELECT setseed(0.5)", deny, "setseed"},
		{"which_secret", "SELECT which_secret('s3://b/x', 's3')", deny, "which_secret"},
		{"replacement scan path", "SELECT * FROM '/proc/self/environ'", deny, "files or URLs"},
		{"replacement scan s3", "SELECT * FROM 's3://bucket/x.parquet'", deny, "files or URLs"},
		{"replacement scan csv", "FROM 'data.csv'", deny, "files or URLs"},
		{"replacement scan in join", "SELECT * FROM t JOIN 'https://x/y.parquet' USING (id)", deny, "files or URLs"},
		// DuckDB joins a qualified name that binds to no table into a path:
		// `data.csv` is schema "data", table "csv", and reads ./data.csv.
		{"dotted file name", "SELECT * FROM data.csv", deny, "file type"},
		{"dotted file name, from-first", "FROM data.parquet", deny, "file type"},
		{"dotted file name, quoted parts", `SELECT * FROM "data"."csv"`, deny, "file type"},
		{"dotted file name, three parts", "SELECT * FROM a.b.json", deny, "file type"},
		{"dotted file name, compressed", "SELECT * FROM f.csv.gz", deny, "file type"},
		{"dotted file name, upper case", "SELECT * FROM DATA.CSV", deny, "file type"},
		{"dotted database file", "SELECT * FROM x.duckdb", deny, "file type"},
		{"dotted file name in join", "SELECT * FROM lake.ns.t JOIN data.csv USING (id)", deny, "file type"},
		{"dotted file name in subquery", "SELECT * FROM (SELECT * FROM data.csv)", deny, "file type"},
		{"dotted file name in cte", "WITH x AS (FROM data.csv) SELECT * FROM x", deny, "file type"},
		{"describe dotted file name", "DESCRIBE data.csv", deny, "file type"},
		{"summarize dotted file name", "SUMMARIZE data.csv", deny, "file type"},
		{"quoted part with a dot", `SELECT * FROM dir."f.csv"`, deny, "files or URLs"},
		{"path in a middle part of a long name", `FROM a."csv?".b.c`, deny, "files or URLs"},
		{"file type in a long name", "FROM a.b.c.d.csv", deny, "file type"},
		{"one-part table named like a type", "SELECT * FROM csv", allow, ""},
		{"namespace named like a type", "SELECT * FROM lake.db.orders", allow, ""},
		{"column named like a type", "SELECT t.csv FROM lake.ns.t", allow, ""},
		{"information_schema", "SELECT * FROM information_schema.tables", allow, ""},
		{"two-part lake table", "SELECT * FROM ns.tbl", allow, ""},

		// --- not SQL at all
		{"empty", "", deny, "empty"},
		{"only a comment", "-- nothing", deny, "empty"},
		{"syntax error", "SELEC 1", parseErr, ""},
		{"unterminated comment", "/* SELECT 1", parseErr, ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := g.CheckReadOnly(context.Background(), tc.sql)
			got := classify(err)
			if tc.want == refuse && (got == deny || got == parseErr) {
				got = refuse
			}
			if got != tc.want {
				t.Fatalf("CheckReadOnly(%q) = %v (%v), want %v", tc.sql, got, err, tc.want)
			}
			if tc.match != "" && !strings.Contains(err.Error(), tc.match) {
				t.Fatalf("CheckReadOnly(%q) error %q does not mention %q", tc.sql, err, tc.match)
			}
		})
	}
}

func TestExtensionStatements(t *testing.T) {
	g := newGuard(t)

	cases := []struct {
		sql     string
		want    bool
		wantErr bool
	}{
		{"LOAD httpfs", true, false},
		{"INSTALL spatial", true, false},
		{"FORCE INSTALL spatial FROM 'https://example.com'", true, false},
		{"UPDATE EXTENSIONS", true, false},
		{"SELECT 1; LOAD httpfs", true, false},
		{"SELECT 1; INSTALL spatial; SELECT 2", true, false},
		{"CREATE TABLE t (i INT); LOAD 'spatial'", true, false},
		{"select * from lake.ns.missing; load httpfs", true, false},
		{"SELECT 1", false, false},
		{"SELECT 1; SELECT 2", false, false},
		{"INSERT INTO t VALUES (1); SELECT * FROM t", false, false},
		{"SELECT 'LOAD httpfs'", false, false},
		{"-- LOAD httpfs\nSELECT 1", false, false},
		{"", false, false},
		{"SELEC 1; LOAD httpfs", false, true},
	}
	for _, tc := range cases {
		got, err := g.ExtensionStatements(tc.sql)
		if (err != nil) != tc.wantErr {
			t.Fatalf("ExtensionStatements(%q) error = %v, wantErr %v", tc.sql, err, tc.wantErr)
		}
		if got != tc.want {
			t.Errorf("ExtensionStatements(%q) = %v, want %v", tc.sql, got, tc.want)
		}
	}
}

// TestGuardHasNoSideEffects pins that classifying never reaches the outside
// world, even for statements whose bind step would: the guard's own instance
// has external access disabled.
func TestGuardHasNoSideEffects(t *testing.T) {
	g := newGuard(t)
	dir := t.TempDir()
	// A script whose LOAD would only be detected after preparing a COPY: the
	// COPY must not have written anything.
	if _, err := g.ExtensionStatements("COPY (SELECT 1) TO '" + dir + "/leak.csv'; LOAD httpfs"); err != nil {
		t.Fatal(err)
	}
	if _, err := g.ExtensionStatements("CREATE TABLE gone AS SELECT 1"); err != nil {
		t.Fatal(err)
	}
	if err := g.CheckReadOnly(context.Background(), "SELECT * FROM gone"); err != nil {
		t.Fatalf("plain select refused: %v", err)
	}
	var n int
	if err := g.astDB.QueryRowContext(context.Background(), "SELECT count(*) FROM duckdb_tables()").Scan(&n); err != nil || n != 0 {
		t.Fatalf("guard instance gained tables: n=%d err=%v", n, err)
	}
	if _, err := g.astDB.ExecContext(context.Background(), "SET enable_external_access = true"); err == nil {
		t.Fatal("guard instance configuration is not locked")
	}
}

func TestGuardConcurrent(t *testing.T) {
	g := newGuard(t)
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				if i%2 == 0 {
					if err := g.CheckReadOnly(context.Background(), "SELECT * FROM range(3)"); err != nil {
						t.Error(err)
						return
					}
				} else if ok, err := g.ExtensionStatements("SELECT 1; LOAD x"); err != nil || !ok {
					t.Errorf("ExtensionStatements = %v, %v", ok, err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestClosedGuard(t *testing.T) {
	g, err := New()
	if err != nil {
		t.Fatal(err)
	}
	g.Close()
	g.Close()
	if err := g.CheckReadOnly(context.Background(), "SELECT 1"); err == nil {
		t.Fatal("closed guard allowed a statement")
	}
	if _, err := g.ExtensionStatements("SELECT 1"); err == nil {
		t.Fatal("closed guard classified a statement")
	}
}

// TestCheckReadOnlyResolving: a qualified name ending in a file type is
// asked about, and allowed only when it names a table; every other check
// still applies, and a lookup that fails refuses.
func TestCheckReadOnlyResolving(t *testing.T) {
	g := newGuard(t)
	tables := map[string]bool{"ns.json": true, "lake.raw.db": true}
	var asked []string
	resolve := func(_ context.Context, parts []string) (bool, error) {
		name := strings.Join(parts, ".")
		asked = append(asked, name)
		if name == "broken.csv" {
			return false, errors.New("catalog unreachable")
		}
		return tables[name], nil
	}
	for _, tc := range []struct {
		sql   string
		ok    bool
		match string
		ask   string
	}{
		{"SELECT * FROM ns.json", true, "", "ns.json"},
		{`SELECT * FROM "ns"."json"`, true, "", "ns.json"},
		{"SELECT * FROM lake.raw.db", true, "", "lake.raw.db"},
		{"SELECT * FROM lake.ns.t JOIN ns.json USING (id)", true, "", "ns.json"},
		{"SELECT * FROM lake.ns.t", true, "", ""},
		{"SELECT * FROM data.csv", false, "names no table", "data.csv"},
		{"SELECT * FROM ns.json JOIN data.csv USING (id)", false, "names no table", "*"}, // the walk's order is a map's
		{"SELECT * FROM broken.csv", false, "could not check", "broken.csv"},
		{"SELECT * FROM a.b.c.json", false, "names no table", ""},
		{`SELECT * FROM dir."f.csv"`, false, "files or URLs", ""},
		{"SELECT * FROM read_csv('ns.json')", false, "read_csv", ""},
	} {
		asked = nil
		err := g.CheckReadOnlyResolving(context.Background(), tc.sql, resolve)
		if tc.ok != (err == nil) {
			t.Errorf("%q: %v, want ok=%v", tc.sql, err, tc.ok)
		} else if !tc.ok && !strings.Contains(err.Error(), tc.match) {
			t.Errorf("%q: %v, want it to mention %q", tc.sql, err, tc.match)
		}
		if got := strings.Join(asked, ","); tc.ask != "*" && got != tc.ask {
			t.Errorf("%q asked about %q, want %q", tc.sql, got, tc.ask)
		}
	}
}
