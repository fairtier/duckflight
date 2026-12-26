//go:build duckdb_arrow

package engine

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fairtier/duckflight/internal/config"
)

// TestMainEngineLockedDown pins what the main instance refuses by default,
// below any statement policy of the server: DuckDB itself enforces it on every
// connection, the first one and its replacements.
func TestMainEngineLockedDown(t *testing.T) {
	ctx := context.Background()
	allowed := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "f.csv"), []byte("a\n1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(allowed, "f.csv"), []byte("a\n1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	eng, err := NewEngine(&config.Config{
		MemoryLimit: "256MB", MaxThreads: 1, PoolSize: 1,
		TempDirectory:      filepath.Join(t.TempDir(), "spill"),
		AllowedDirectories: []string{allowed + "/"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = eng.Close() }()

	for round := range 2 { // the booting connection, then a replacement
		ac, err := eng.Pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for q, want := range map[string]string{
			"SELECT * FROM read_text('/proc/self/environ')":            "disabled by configuration",
			"SELECT * FROM read_blob('/proc/self/cmdline')":            "disabled by configuration",
			"SELECT * FROM glob('/proc/self/*')":                       "disabled by configuration",
			"SELECT * FROM read_csv('" + outside + "/f.csv')":          "disabled by configuration",
			"COPY (SELECT 1) TO '" + outside + "/x.csv'":               "disabled by configuration",
			"COPY (SELECT 1) TO 's3://any-bucket/x.parquet'":           "disabled by configuration",
			"SELECT * FROM read_csv('http://127.0.0.1:1/x.csv')":       "disabled by configuration",
			"ATTACH '" + outside + "/x.duckdb' AS x":                   "disabled by configuration",
			"INSTALL spatial":                                          "",
			"LOAD spatial":                                             "disabled through configuration",
			"SET enable_external_access = true":                        "",
			"SET allowed_directories = ['/']":                          "",
			"SET allowed_paths = ['/proc/self/environ']":               "",
			"SET http_proxy = '127.0.0.1:1'":                           "locked",
			"SET temp_directory = '/proc/self'":                        "",
			"SET TimeZone = 'UTC'":                                     "locked",
			"RESET memory_limit":                                       "locked",
			"FROM enable_profiling()":                                  "locked",
			"CALL enable_logging('HTTP')":                              "locked",
			"SELECT * FROM duckdb_secrets(redact := false)":            "",
			"CREATE PERSISTENT SECRET p (TYPE http, BEARER_TOKEN 'x')": "",
			"SET allow_persistent_secrets = true":                      "",
			"SET allow_unredacted_secrets = true":                      "",
			"SET allow_community_extensions = true":                    "",
			"SET lock_configuration = false":                           "locked",
		} {
			if _, err := ac.ExecContext(ctx, q); err == nil {
				t.Errorf("round %d: %q succeeded", round, q)
			} else if !strings.Contains(err.Error(), want) {
				t.Errorf("round %d: %q: %v, want %q", round, q, err, want)
			}
		}
		// What clients legitimately do still works: tables, temp tables,
		// transactions, USE, files inside the allowlist.
		for _, q := range []string{
			"CREATE OR REPLACE TABLE memory.main.t AS SELECT range AS i FROM range(10)",
			"INSERT INTO memory.main.t VALUES (10)",
			"CREATE TEMP TABLE tt AS SELECT 1 AS x",
			"BEGIN", "UPDATE memory.main.t SET i = i + 1 WHERE i = 10", "COMMIT",
			"USE memory.main",
			"SELECT * FROM read_csv('" + allowed + "/f.csv')",
			"COPY (SELECT 1 AS a) TO '" + allowed + "/out.csv'",
			"ATTACH ':memory:' AS scratch",
			"DETACH scratch",
		} {
			if _, err := ac.ExecContext(ctx, q); err != nil {
				t.Errorf("round %d: %q: %v", round, q, err)
			}
		}
		eng.Pool.Discard(ac)
	}
}

// TestMainEngineLoadExtensions loads a configured extension before the
// lockdown, which is the only time it can be.
func TestMainEngineLoadExtensions(t *testing.T) {
	cfg := &config.Config{LoadExtensions: []string{"json", `x"; SELECT 1; --`}, ReadOnly: &config.ReadOnlyConfig{}}
	_, boot, _ := bootPlan(cfg, modeLocked)
	var got []string
	for _, b := range boot {
		if strings.HasPrefix(b.sql, "LOAD ") {
			got = append(got, b.sql)
		}
	}
	want := []string{`LOAD "json"`, `LOAD "x""; SELECT 1; --"`}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("LOAD statements = %q, want %q", got, want)
	}
	// The read-only instance does not load them.
	_, boot, _ = bootPlan(cfg, modeReadOnly)
	for _, b := range boot {
		if strings.HasPrefix(b.sql, "LOAD ") {
			t.Fatalf("read-only instance loads %s", b.sql)
		}
	}
}
