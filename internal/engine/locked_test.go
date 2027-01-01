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
		// Every refusal asserts its own reason, so that a statement refused
		// for another one (a typo, a missing file) cannot pass for the
		// lockdown.
		const fsOff = "file system operations are disabled by configuration"
		locked := func(option string) string {
			return `Cannot change configuration option "` + option + `" - the configuration has been locked`
		}
		for q, want := range map[string]string{
			"SELECT * FROM read_text('/proc/self/environ')":            `Cannot access file "/proc/self/environ" - ` + fsOff,
			"SELECT * FROM read_blob('/proc/self/cmdline')":            `Cannot access file "/proc/self/cmdline" - ` + fsOff,
			"SELECT * FROM glob('/proc/self/*')":                       `Cannot access file "/proc/self/*" - ` + fsOff,
			"SELECT * FROM read_csv('" + outside + "/f.csv')":          `Cannot access file "` + outside + `/f.csv" - ` + fsOff,
			"COPY (SELECT 1) TO '" + outside + "/x.csv'":               `Cannot access file "` + outside + `/x.csv" - ` + fsOff,
			"COPY (SELECT 1) TO 's3://any-bucket/x.parquet'":           `Cannot access file "s3://any-bucket/x.parquet" - ` + fsOff,
			"SELECT * FROM read_csv('http://127.0.0.1:1/x.csv')":       `Cannot access file "http://127.0.0.1:1/x.csv" - ` + fsOff,
			"ATTACH '" + outside + "/x.duckdb' AS x":                   `Cannot access file "` + filepath.Join(outside, "x.duckdb") + `" - ` + fsOff,
			"INSTALL spatial":                                          fsOff, // on the extension directory
			"LOAD spatial":                                             "Loading external extensions is disabled through configuration",
			"SET enable_external_access = true":                        locked("enable_external_access"),
			"SET allowed_directories = ['/']":                          locked("allowed_directories"),
			"SET allowed_paths = ['/proc/self/environ']":               locked("allowed_paths"),
			"SET http_proxy = '127.0.0.1:1'":                           locked("http_proxy"),
			"SET temp_directory = '/proc/self'":                        locked("temp_directory"),
			"SET TimeZone = 'UTC'":                                     locked("TimeZone"),
			"RESET memory_limit":                                       locked("memory_limit"),
			"FROM enable_profiling()":                                  locked("enable_profiling"),
			"CALL enable_logging('HTTP')":                              locked("enable_logging"),
			"SELECT * FROM duckdb_secrets(redact := false)":            "Displaying unredacted secrets is disabled",
			"CREATE PERSISTENT SECRET p (TYPE http, BEARER_TOKEN 'x')": "Persistent secrets are disabled",
			"SET allow_persistent_secrets = true":                      locked("allow_persistent_secrets"),
			"SET allow_unredacted_secrets = true":                      locked("allow_unredacted_secrets"),
			"SET allow_community_extensions = true":                    locked("allow_community_extensions"),
			"SET lock_configuration = false":                           locked("lock_configuration"),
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

// TestLockedEnginesRefuseDottedFileNames pins the engine half below the
// parser check's [sqlguard] namesFile rule: DuckDB joins a qualified name
// that binds to no table into a path (`FROM data.csv` reads ./data.csv, and
// `dir."f.csv"` reads dir.f.csv), and a locked-down instance, main or
// read-only, refuses the file read itself. It also pins the one local
// directory both instances still reach, their own temp_directory, which
// DuckDB admits implicitly (README, Known gaps).
func TestLockedEnginesRefuseDottedFileNames(t *testing.T) {
	ctx := context.Background()
	cwd := t.TempDir()
	spill := filepath.Join(t.TempDir(), "spill")
	for _, p := range []string{
		filepath.Join(cwd, "data.csv"), filepath.Join(cwd, "dir.f.csv"),
		filepath.Join(spill, "f.csv"), filepath.Join(spill, "read-only", "f.csv"),
	} {
		if err := os.MkdirAll(filepath.Dir(p), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("a\nleaked\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(cwd)
	base := config.Config{MemoryLimit: "256MB", MaxThreads: 1, PoolSize: 1, TempDirectory: spill}
	mainEng, err := NewEngine(&base)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mainEng.Close() }()
	roCfg := base
	roCfg.ReadOnly = &config.ReadOnlyConfig{}
	ro, err := NewReadOnlyEngine(&roCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ro.Close() }()

	const fsOff = "file system operations are disabled by configuration"
	for name, tc := range map[string]struct {
		eng     *Engine
		ownTemp string
	}{
		"main":      {mainEng, spill},
		"read-only": {ro, filepath.Join(spill, "read-only")},
	} {
		ac, err := tc.eng.Pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for q, file := range map[string]string{
			"SELECT * FROM data.csv":     "data.csv",
			`SELECT * FROM "data"."csv"`: "data.csv",
			`SELECT * FROM dir."f.csv"`:  "dir.f.csv",
			"DESCRIBE data.csv":          "data.csv",
		} {
			if v, err := queryOne(ctx, ac, q); err == nil {
				t.Errorf("%s: %q read %q", name, q, v)
			} else if want := `Cannot access file "` + file + `" - ` + fsOff; !strings.Contains(err.Error(), want) {
				t.Errorf("%s: %q: %v, want %q", name, q, err, want)
			}
		}
		// The residual: DuckDB admits its temp_directory implicitly. If this
		// starts failing, DuckDB closed it: update the README's Known gaps.
		if v, err := queryOne(ctx, ac, `SELECT * FROM "`+tc.ownTemp+`/f.csv"`); err != nil || v != "leaked" {
			t.Errorf("%s: own temp_directory read = %q, %v; README Known gaps says it is readable", name, v, err)
		}
		tc.eng.Pool.Discard(ac)
	}
}
