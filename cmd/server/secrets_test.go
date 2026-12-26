package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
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
