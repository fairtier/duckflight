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
	t.Setenv("S3_SECRET_KEY_FILE", filepath.Join(dir, "missing"))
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
	if got["S3_SECRET_KEY"] != "" {
		t.Errorf("a missing _FILE must read as unset, got %q", got["S3_SECRET_KEY"])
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
