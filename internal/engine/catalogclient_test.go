//go:build duckdb_arrow

package engine

import (
	"context"
	"database/sql"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/duckdb/duckdb-go/v2"

	"github.com/fairtier/duckflight/internal/config"
)

func catalogTestConfig(tokenURL string, ro *config.ReadOnlyConfig) *config.Config {
	return &config.Config{
		IcebergEndpoint:     "http://catalog.invalid/catalog",
		IcebergWarehouse:    "w",
		IcebergClientID:     "main-id",
		IcebergClientSecret: "main-secret",
		IcebergOAuth2URI:    tokenURL,
		ReadOnly:            ro,
	}
}

func bootStatementSQL(t *testing.T, boot []bootStatement, label string) string {
	t.Helper()
	for _, b := range boot {
		if b.label == label {
			return b.sql
		}
	}
	t.Fatalf("no boot statement %q", label)
	return ""
}

// TestCatalogClientPerInstance: the read-only instance signs in with its own
// catalog client when it has one, the main instance always with its own, and
// a read-only instance without one keeps the main client (as before 0.6.1).
func TestCatalogClientPerInstance(t *testing.T) {
	cases := []struct {
		name     string
		ro       *config.ReadOnlyConfig
		mode     bootMode
		want     string
		mustSkip string
	}{
		{"main, read-only client set", &config.ReadOnlyConfig{IcebergClientID: "ro-id", IcebergClientSecret: "ro-secret"}, modeLocked, "'main-id'", "ro-"},
		{"read-only, own client", &config.ReadOnlyConfig{IcebergClientID: "ro-id", IcebergClientSecret: "ro-secret"}, modeReadOnly, "'ro-id'", "main-"},
		{"read-only, no own client", &config.ReadOnlyConfig{}, modeReadOnly, "'main-id'", "ro-"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := catalogTestConfig("https://idp.invalid/token", tc.ro)
			_, boot, _ := bootPlan(cfg, tc.mode)
			secret := bootStatementSQL(t, boot, "create iceberg secret")
			if !strings.Contains(secret, tc.want) || strings.Contains(secret, tc.mustSkip) {
				t.Fatalf("secret statement uses the wrong client (want %s, not %s*)", tc.want, tc.mustSkip)
			}
			if attach := bootStatementSQL(t, boot, labelAttach); !strings.Contains(attach, "SECRET 'iceberg_secret'") {
				t.Fatalf("attach does not use the secret: %s", attach)
			}
		})
	}

	// The token URL is admitted for a read-only instance whose only client is
	// its own.
	cfg := catalogTestConfig("https://idp.invalid/token", &config.ReadOnlyConfig{IcebergClientID: "ro-id", IcebergClientSecret: "s"})
	cfg.IcebergClientID = ""
	if got := readOnlyAllowedPaths(cfg); strings.Join(got, ",") != "https://idp.invalid/token" {
		t.Fatalf("read-only allowed paths = %v", got)
	}
	if got := tokenAllowedPaths(cfg, false); got != nil {
		t.Fatalf("main allowed paths without a main client = %v", got)
	}
}

// TestReadOnlyCatalogClientFetchesItsOwnToken runs the read-only instance's
// secret statement against a token endpoint and checks which client asks:
// what the catalog sees is what decides what it lets the instance do.
func TestReadOnlyCatalogClientFetchesItsOwnToken(t *testing.T) {
	var (
		mu      sync.Mutex
		clients []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		form, _ := url.ParseQuery(string(body))
		id := form.Get("client_id")
		if id == "" {
			if u, _, ok := r.BasicAuth(); ok {
				id = u
			}
		}
		mu.Lock()
		clients = append(clients, id)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"t","token_type":"bearer","expires_in":3600}`)
	}))
	t.Cleanup(srv.Close)

	cfg := catalogTestConfig(srv.URL+"/token", &config.ReadOnlyConfig{IcebergClientID: "ro-id", IcebergClientSecret: "ro-secret"})
	connector, err := duckdb.NewConnector(readOnlyDSN, nil)
	if err != nil {
		t.Fatal(err)
	}
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(1)
	ctx := context.Background()
	for _, ext := range []string{"httpfs", "iceberg"} {
		if _, err := db.ExecContext(ctx, "INSTALL "+ext); err != nil {
			t.Fatalf("INSTALL %s: %v", ext, err)
		}
		if _, err := db.ExecContext(ctx, "LOAD "+ext); err != nil {
			t.Fatalf("LOAD %s: %v", ext, err)
		}
	}
	_, boot, _ := bootPlan(cfg, modeReadOnly)
	if _, err := db.ExecContext(ctx, bootStatementSQL(t, boot, "create iceberg secret")); err != nil {
		t.Fatalf("create iceberg secret: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(clients, ",") != "ro-id" {
		t.Fatalf("token requested by %v, want only ro-id", clients)
	}
}
