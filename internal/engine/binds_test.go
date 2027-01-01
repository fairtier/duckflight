//go:build duckdb_arrow

package engine

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/fairtier/duckflight/internal/config"
)

// TestBindsTable pins BindsTable's answers on a read-only instance, against
// DuckDB's real errors. The case that matters is a view whose body no longer
// binds: DuckDB fails its probe with the same Catalog error a missing name
// gets ("Table with name gone does not exist!"), and it must still read as a
// view, not as a name that binds nothing.
func TestBindsTable(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	// A file the replacement scan would read, were the instance not locked.
	if err := os.WriteFile(filepath.Join(cwd, "data.csv"), []byte("a\n1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(cwd)
	eng := newReadOnlyTestEngine(t, &config.ReadOnlyConfig{}, t.TempDir())
	ac, err := eng.Pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Pool.Discard(ac)
	for _, q := range []string{
		"CREATE SCHEMA ns",
		"CREATE TABLE ns.json AS SELECT 1 AS v",
		"CREATE VIEW ns.tsv AS SELECT v FROM ns.json",
		// A view over a table dropped since.
		"CREATE TABLE ns.gone AS SELECT 1 AS v",
		"CREATE VIEW ns.csv AS SELECT v FROM ns.gone",
		"DROP TABLE ns.gone",
		// A view over a column dropped since (a Binder error).
		"CREATE TABLE ns.wide AS SELECT 1 AS v, 2 AS w",
		"CREATE VIEW ns.parquet AS SELECT w FROM ns.wide",
		"ALTER TABLE ns.wide DROP COLUMN w",
		// A view over a schema dropped since.
		"CREATE SCHEMA old",
		"CREATE TABLE old.t AS SELECT 1 AS v",
		"CREATE VIEW ns.jsonl AS SELECT v FROM old.t",
		"DROP SCHEMA old CASCADE",
	} {
		if _, err := ac.ExecContext(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}

	// The broken views fail as DuckDB fails them, with a missing table's
	// Catalog error: the very error a miss of the name gets.
	_, err = queryOne(ctx, ac, "SELECT * FROM ns.csv")
	var de *duckdb.Error
	if !errors.As(err, &de) || de.Type != duckdb.ErrorTypeCatalog || !strings.Contains(de.Msg, "gone") {
		t.Fatalf("view over a dropped table: want a Catalog error naming gone, got %v", err)
	}

	for _, tc := range []struct {
		parts []string
		want  bool
	}{
		{[]string{"ns", "json"}, true},
		{[]string{"NS", "JSON"}, true},
		{[]string{"memory", "ns", "json"}, true},
		{[]string{"ns", "tsv"}, true},
		{[]string{"ns", "csv"}, true}, // view over a dropped table
		{[]string{"Memory", "NS", "CSV"}, true},
		{[]string{"ns", "parquet"}, true}, // view over a dropped column
		{[]string{"ns", "jsonl"}, true},   // view over a dropped schema
		{[]string{"data", "csv"}, false},  // the file: Permission error
		{[]string{"ns", "nope"}, false},   // Catalog error: no such table
		{[]string{"ns", "xlsx"}, false},   // the excel reader cannot load
		{[]string{"nocat", "ns", "csv"}, false},
		{[]string{"memory", "other", "csv"}, false},
		{[]string{"other", "ns", "csv"}, false},
		{[]string{"memory", "other"}, false},
		// Wider than the binder: a two-part name matches a view in any
		// schema of the catalog it names. The statement then binds nothing
		// and the locked-down instance refuses the file (namesView).
		{[]string{"memory", "csv"}, true},
		{[]string{"ns", "csv", "gz"}, false},
	} {
		got, err := ac.BindsTable(ctx, tc.parts)
		if err != nil {
			t.Errorf("BindsTable(%q): %v", tc.parts, err)
			continue
		}
		if got != tc.want {
			t.Errorf("BindsTable(%q) = %v, want %v", tc.parts, got, tc.want)
		}
	}

	// A canceled caller gets its own error, not an answer.
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := ac.BindsTable(cctx, []string{"data", "csv"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: want context.Canceled, got %v", err)
	}
}

// TestBindsNothingGoesByType: the classification is by DuckDB's error type,
// so no message text (a view's "does not exist" above all) decides it.
func TestBindsNothingGoesByType(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{&duckdb.Error{Type: duckdb.ErrorTypeCatalog, Msg: "Catalog Error: Table with name x does not exist!"}, true},
		{&duckdb.Error{Type: duckdb.ErrorTypePermission, Msg: "Permission Error: Cannot access file"}, true},
		{&duckdb.Error{Type: duckdb.ErrorTypeAutoLoad, Msg: "Extension Autoloading Error"}, true},
		{&duckdb.Error{Type: duckdb.ErrorTypeMissingExtension, Msg: "Missing Extension Error"}, true},
		{&duckdb.Error{Type: duckdb.ErrorTypeIO, Msg: "IO Error: object does not exist"}, false},
		{&duckdb.Error{Type: duckdb.ErrorTypeHTTP, Msg: "HTTP Error: 404 does not exist"}, false},
		{&duckdb.Error{Type: duckdb.ErrorTypeBinder, Msg: "Binder Error: column does not exist"}, false},
		{errors.New("Catalog Error: Table with name x does not exist!"), false},
	} {
		if got := bindsNothing(tc.err); got != tc.want {
			t.Errorf("bindsNothing(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}
