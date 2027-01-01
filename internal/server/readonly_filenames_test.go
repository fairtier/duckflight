//go:build duckdb_arrow

package server_test

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/engine"
	"github.com/fairtier/duckflight/internal/server"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
)

// TestReadOnlyFileNamedTables: a qualified name ending in a file type is a
// table when the catalog has one (dlt names tables after resources, so
// `raw.json` happens) and a file only when it names nothing. The read-only
// plane allows the first and refuses the second in the parser check, which
// resolves the name on the plane's own instance.
func TestReadOnlyFileNamedTables(t *testing.T) {
	cwd := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(cwd, "data.csv"), []byte("a\nleaked\n"), 0o600))
	t.Chdir(cwd)

	// The read-only instance's own memory catalog stands in for the lake:
	// the tables are created on it directly, under the parser check, because
	// no read-only caller may create one.
	restore := server.SetReadOnlyEngineConstructor(func(cfg *config.Config) (*engine.Engine, error) {
		eng, err := engine.NewReadOnlyEngine(cfg)
		if err != nil {
			return nil, err
		}
		ac, err := eng.Pool.Acquire(context.Background())
		if err != nil {
			return nil, err
		}
		defer eng.Pool.Discard(ac)
		for _, q := range []string{
			"CREATE SCHEMA ns",
			"CREATE TABLE ns.json AS SELECT 7 AS v",
			"CREATE TABLE ns.db AS SELECT 8 AS v",
			"CREATE VIEW ns.csv AS SELECT 9 AS v",
			// A view over a table dropped since: it names a view, whose
			// body no longer binds.
			"CREATE TABLE ns.gone AS SELECT 1 AS v",
			"CREATE VIEW ns.tsv AS SELECT v FROM ns.gone",
			"DROP TABLE ns.gone",
		} {
			if _, err := ac.ExecContext(context.Background(), q); err != nil {
				return nil, err
			}
		}
		return eng, nil
	})
	defer restore()
	f := newReadOnlyFixture(t, true)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	ro := f.dial(t, &bearer{token: roToken})

	for q, want := range map[string]string{
		"SELECT v FROM ns.json":                           "7",
		`SELECT v FROM "ns"."json"`:                       "7",
		"SELECT v FROM memory.ns.json":                    "7",
		"SELECT v FROM NS.JSON":                           "7",
		"FROM ns.db SELECT v":                             "8",
		"SELECT v FROM ns.csv":                            "9",
		"SELECT count(*) FROM ns.json JOIN ns.db ON true": "1",
		"SELECT count(*) FROM information_schema.tables":  "4",
		"SELECT v FROM (SELECT v FROM ns.json) AS csv":    "7",
	} {
		got, err := queryString(ctx, ro, q)
		require.NoError(t, err, q)
		require.Equal(t, want, got, q)
	}
	for _, q := range []string{
		"SELECT * FROM data.csv",
		`SELECT * FROM "data"."csv"`,
		"DESCRIBE data.csv",
		"SELECT * FROM ns.parquet",
		"SELECT v FROM ns.json JOIN data.csv ON true",
		"SELECT * FROM memory.ns.json.gz",
	} {
		_, err := queryString(ctx, ro, q)
		requireCode(t, codes.PermissionDenied, err, q)
		require.ErrorContains(t, err, "names no table", q)
	}

	// The broken view is not refused as naming nothing: DuckDB fails its
	// body with the Catalog error a missing name gets, and that is the
	// error the caller sees, as for any view.
	for _, q := range []string{"SELECT v FROM ns.tsv", "SELECT v FROM memory.ns.tsv"} {
		_, err := queryString(ctx, ro, q)
		requireCode(t, codes.NotFound, err, q)
		require.ErrorContains(t, err, "Table with name gone does not exist", q)
		require.NotContains(t, err.Error(), "names no table", q)
	}

	// Prepared statements: the schema probe is checked before it holds a
	// connection, so as many concurrent prepares as the pool has
	// connections (2) each get their schema at once. Resolving while
	// holding one starved the pool for the lookup's whole timeout.
	start := time.Now()
	var wg sync.WaitGroup
	schemas := make([]bool, 2)
	errs := make([]error, 2)
	for i := range schemas {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ps, err := ro.Prepare(ctx, "SELECT v FROM ns.json")
			if err != nil {
				errs[i] = err
				return
			}
			schemas[i] = ps.DatasetSchema() != nil
			_ = ps.Close(ctx)
		}()
	}
	wg.Wait()
	for i := range schemas {
		require.NoError(t, errs[i])
		require.True(t, schemas[i], "prepare %d returned no schema", i)
	}
	require.Less(t, time.Since(start), 5*time.Second)
	_, err := ro.Prepare(ctx, "SELECT * FROM data.csv")
	requireCode(t, codes.PermissionDenied, err)
}
