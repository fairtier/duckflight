//go:build duckdb_arrow

package engine

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/fairtier/duckflight/internal/config"
)

// TestNoPersistentSecrets: no instance reads or writes DuckDB's persistent
// secrets (~/.duckdb/stored_secrets), unrestricted included, where a client
// may SET anything. A secret planted there before the start is not loaded, a
// client can neither store one nor turn persistence back on, and that holds
// on a replacement connection too.
func TestNoPersistentSecrets(t *testing.T) {
	for _, unrestricted := range []bool{true, false} {
		name := "locked"
		if unrestricted {
			name = "unrestricted"
		}
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			stored := filepath.Join(home, ".duckdb", "stored_secrets")
			plantPersistentSecret(t)
			planted := storedSecretFiles(t, stored)
			if !slices.Equal(planted, []string{"planted.duckdb_secret"}) {
				t.Fatalf("planting the secret left %q in %s", planted, stored)
			}

			ctx := context.Background()
			eng, err := NewEngine(&config.Config{MemoryLimit: "256MB", MaxThreads: 1, PoolSize: 1, Unrestricted: unrestricted})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = eng.Close() }()

			for round := range 2 { // the booting connection, then a replacement
				ac, err := eng.Pool.Acquire(ctx)
				if err != nil {
					t.Fatal(err)
				}
				const changing = "Changing Secret Manager settings after the secret manager is used is not allowed"
				const disabled = "Persistent secrets are disabled"
				// A client's very first statement on a fresh instance must
				// already be refused: before the secret manager has run,
				// DuckDB accepts SET allow_persistent_secrets.
				for _, step := range []struct{ q, want string }{
					{"SET allow_persistent_secrets = true", changing},
					{"SET GLOBAL allow_persistent_secrets = true", changing},
					{"SET secret_directory = " + quoteLiteral(filepath.Join(home, "elsewhere")), changing},
					{"CREATE PERSISTENT SECRET p (TYPE http, BEARER_TOKEN 'x')", disabled},
					{"CREATE SECRET p2 IN LOCAL_FILE (TYPE http, BEARER_TOKEN 'x')", disabled},
				} {
					want := step.want
					if !unrestricted && strings.HasPrefix(step.q, "SET ") {
						// lock_configuration refuses the SET before the
						// secret manager sees it.
						want = "locked"
					}
					if _, err := ac.ExecContext(ctx, step.q); err == nil {
						t.Errorf("round %d: %q succeeded", round, step.q)
					} else if !strings.Contains(err.Error(), want) {
						t.Errorf("round %d: %q: %v, want %q", round, step.q, err, want)
					}
				}
				// Only now: duckdb_secrets() starts the secret manager itself,
				// so querying it first would hide a boot that does not.
				if got := queryStrings(t, ac, "SELECT name FROM duckdb_secrets()"); len(got) != 0 {
					t.Errorf("round %d: secrets: %q", round, got)
				}
				eng.Pool.Discard(ac)
			}
			if got := storedSecretFiles(t, stored); !slices.Equal(got, planted) {
				t.Errorf("stored secrets after the run = %q, want only %q", got, planted)
			}
			if _, err := os.Stat(filepath.Join(home, "elsewhere")); !os.IsNotExist(err) {
				t.Errorf("secret_directory was created: %v", err)
			}
		})
	}
}

// plantPersistentSecret stores one persistent secret the way any DuckDB with
// the defaults does: under $HOME/.duckdb/stored_secrets.
func plantPersistentSecret(t *testing.T) {
	t.Helper()
	connector, err := duckdb.NewConnector("", nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	defer func() { _ = db.Close() }()
	if _, err := db.ExecContext(context.Background(), "CREATE PERSISTENT SECRET planted (TYPE http, BEARER_TOKEN 'planted')"); err != nil {
		t.Fatal(err)
	}
}

func storedSecretFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}
