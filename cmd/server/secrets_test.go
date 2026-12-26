package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/fairtier/duckflight/internal/config"
)

// clearSecretEnv makes every secret setting unset for one test.
func clearSecretEnv(t *testing.T) {
	t.Helper()
	for _, name := range secretEnvNames {
		for _, n := range []string{name, name + "_FILE"} {
			t.Setenv(n, "")
			_ = os.Unsetenv(n)
		}
	}
}

func TestLoadSecrets(t *testing.T) {
	clearSecretEnv(t)
	dir := t.TempDir()
	file := filepath.Join(dir, "client-secret")
	if err := os.WriteFile(file, []byte("from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ICEBERG_CLIENT_SECRET_FILE", file)
	t.Setenv("AUTH_TOKENS", "from-env")
	t.Setenv("AUTH_USERS_FILE", filepath.Join(dir, "missing"))
	t.Setenv("AWS_SECRET_ACCESS_KEY", "aws-secret")
	t.Setenv("AWS_ACCESS_KEY_ID", "aws-id")

	got, err := loadSecrets()
	if err != nil {
		t.Fatal(err)
	}
	if got["ICEBERG_CLIENT_SECRET"] != "from-file" {
		t.Errorf("ICEBERG_CLIENT_SECRET = %q, want the file's content without its newline", got["ICEBERG_CLIENT_SECRET"])
	}
	if got["AUTH_TOKENS"] != "from-env" {
		t.Errorf("AUTH_TOKENS = %q", got["AUTH_TOKENS"])
	}
	if got["AUTH_USERS"] != "" {
		t.Errorf("a missing AUTH_* _FILE must read as unset, got %q", got["AUTH_USERS"])
	}
	// Nothing DuckDB could pick up stays in the environment.
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(name, "AWS_") || name == "AUTH_TOKENS" || name == "ICEBERG_CLIENT_SECRET" {
			t.Errorf("%s is still in the environment", name)
		}
	}
}

func TestLoadSecretsRefusesBothForms(t *testing.T) {
	clearSecretEnv(t)
	t.Setenv("AUTH_JWT_SECRET", "x")
	t.Setenv("AUTH_JWT_SECRET_FILE", "/nonexistent")
	if _, err := loadSecrets(); err == nil || !strings.Contains(err.Error(), "AUTH_JWT_SECRET_FILE") {
		t.Fatalf("err = %v, want a refusal naming both settings", err)
	}
}

func TestLoadSecretsUnreadableFile(t *testing.T) {
	clearSecretEnv(t)
	t.Setenv("AUTH_USERS_FILE", t.TempDir()) // a directory: not ENOENT
	_, err := loadSecrets()
	if err == nil {
		t.Fatal("reading a directory as a secret file succeeded")
	}
}

func TestLoadSecretsMissingCatalogFile(t *testing.T) {
	clearSecretEnv(t)
	t.Setenv("ICEBERG_CLIENT_SECRET_FILE", filepath.Join(t.TempDir(), "missing"))
	if _, err := loadSecrets(); err == nil {
		t.Fatal("a missing catalog credential file was taken as unset")
	}
}

func TestLoadSecretsEmptyVariableIsUnset(t *testing.T) {
	clearSecretEnv(t)
	file := filepath.Join(t.TempDir(), "s")
	if err := os.WriteFile(file, []byte("v"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AUTH_TOKENS", "")
	t.Setenv("AUTH_TOKENS_FILE", file)
	got, err := loadSecrets()
	if err != nil || got["AUTH_TOKENS"] != "v" {
		t.Fatalf("got %q, %v", got["AUTH_TOKENS"], err)
	}
}

func TestSetReadOnlyCatalogClient(t *testing.T) {
	ro := func() *config.Config {
		return &config.Config{IcebergEndpoint: "http://c/catalog", ReadOnly: &config.ReadOnlyConfig{}}
	}
	both := map[string]string{"READ_ONLY_ICEBERG_CLIENT_ID": "id", "READ_ONLY_ICEBERG_CLIENT_SECRET": "s"}

	cfg := ro()
	if err := setReadOnlyCatalogClient(cfg, both); err != nil {
		t.Fatal(err)
	}
	if cfg.ReadOnly.IcebergClientID != "id" || cfg.ReadOnly.IcebergClientSecret != "s" {
		t.Fatalf("read-only client not set: %+v", cfg.ReadOnly)
	}

	// Without read-only sessions: ignored, and the server still starts.
	off := &config.Config{IcebergEndpoint: "http://c/catalog"}
	if err := setReadOnlyCatalogClient(off, both); err != nil || off.ReadOnly != nil {
		t.Fatalf("read-only off: err=%v, ReadOnly=%v", err, off.ReadOnly)
	}

	cfg = ro()
	if err := setReadOnlyCatalogClient(cfg, map[string]string{}); err != nil || cfg.ReadOnly.IcebergClientID != "" {
		t.Fatalf("neither set: err=%v, client %q", err, cfg.ReadOnly.IcebergClientID)
	}

	for name, tc := range map[string]struct {
		cfg     *config.Config
		secrets map[string]string
		want    string
	}{
		"id only":     {ro(), map[string]string{"READ_ONLY_ICEBERG_CLIENT_ID": "id"}, "set together"},
		"secret only": {ro(), map[string]string{"READ_ONLY_ICEBERG_CLIENT_SECRET": "s"}, "set together"},
		"no catalog":  {&config.Config{ReadOnly: &config.ReadOnlyConfig{}}, both, "ICEBERG_ENDPOINT"},
	} {
		err := setReadOnlyCatalogClient(tc.cfg, tc.secrets)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", name, err, tc.want)
		}
	}
}

// The read-only client is a credential: read from a file, and gone from the
// environment afterwards.
func TestLoadSecretsReadOnlyCatalogClient(t *testing.T) {
	clearSecretEnv(t)
	dir := t.TempDir()
	for name, v := range map[string]string{"READ_ONLY_ICEBERG_CLIENT_ID": "ro-id", "READ_ONLY_ICEBERG_CLIENT_SECRET": "ro-secret"} {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(name+"_FILE", p)
	}
	got, err := loadSecrets()
	if err != nil {
		t.Fatal(err)
	}
	if got["READ_ONLY_ICEBERG_CLIENT_ID"] != "ro-id" || got["READ_ONLY_ICEBERG_CLIENT_SECRET"] != "ro-secret" {
		t.Fatalf("read-only client = %q/%q", got["READ_ONLY_ICEBERG_CLIENT_ID"], got["READ_ONLY_ICEBERG_CLIENT_SECRET"])
	}
	// A missing file of a catalog credential is an error, as for the main client.
	t.Setenv("READ_ONLY_ICEBERG_CLIENT_ID_FILE", filepath.Join(dir, "absent"))
	if _, err := loadSecrets(); err == nil {
		t.Fatal("missing READ_ONLY_ICEBERG_CLIENT_ID_FILE accepted")
	}
}

func TestReadOnlyCatalogClientRefresher(t *testing.T) {
	clearSecretEnv(t)
	if readOnlyCatalogClientRefresher() != nil {
		t.Fatal("a refresher without files")
	}
	dir := t.TempDir()
	idPath, secretPath := filepath.Join(dir, "id"), filepath.Join(dir, "secret")
	writeFile := func(p, v string) {
		if err := os.WriteFile(p, []byte(v), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	writeFile(idPath, "ro-id\n")
	writeFile(secretPath, "old\n")
	t.Setenv("READ_ONLY_ICEBERG_CLIENT_ID_FILE", idPath)
	t.Setenv("READ_ONLY_ICEBERG_CLIENT_SECRET_FILE", secretPath)
	refresh := readOnlyCatalogClientRefresher()
	if refresh == nil {
		t.Fatal("no refresher with both files")
	}
	writeFile(secretPath, "new\n")
	id, secret, err := refresh()
	if err != nil || id != "ro-id" || secret != "new" {
		t.Fatalf("refresh = %q, %q, %v; want the file's current content", id, secret, err)
	}
	writeFile(secretPath, "")
	if _, _, err := refresh(); err == nil {
		t.Fatal("half a client accepted")
	}
	_ = os.Remove(idPath)
	if _, _, err := refresh(); err == nil || strings.Contains(err.Error(), "new") {
		t.Fatalf("missing file: err = %v", err)
	}
}
