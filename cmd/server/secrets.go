package main

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strings"

	"github.com/fairtier/duckflight/internal/config"
)

// secretEnvNames are the settings that carry a credential. Each can be given
// as the variable itself or as <NAME>_FILE, the path of a file holding the
// value (a mounted Kubernetes Secret, a Docker secret).
//
// Prefer the file. Whatever reaches the process environment stays readable in
// /proc/self/environ for the life of the process: the kernel serves that file
// from the memory the environment was passed in, and unsetenv only edits
// libc's copy of the list (measured with Go 1.27 on Linux). The locked-down
// engine cannot open /proc/self/environ or the Secret files, so for SQL the two
// are the same; the file still keeps the value out of everything else that
// reads a process's environment.
var secretEnvNames = []string{
	"AUTH_TOKENS",
	"AUTH_READONLY_TOKENS",
	"AUTH_USERS",
	"AUTH_JWT_SECRET",
	"ICEBERG_CLIENT_ID",
	"ICEBERG_CLIENT_SECRET",
	"READ_ONLY_ICEBERG_CLIENT_ID",
	"READ_ONLY_ICEBERG_CLIENT_SECRET",
	"S3_ACCESS_KEY",
	"S3_SECRET_KEY",
}

// loadSecrets reads every credential setting, from the variable or its _FILE,
// and then removes the variables from the environment, together with every
// AWS_* variable. That is what DuckDB reads: on loading httpfs it copies
// AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN and AWS_REGION
// into its s3_* settings, where current_setting('s3_secret_access_key')
// returns the key in clear even with external access off and the
// configuration locked (DuckDB 2.0.1). DuckFlight itself reads none of them:
// its storage credentials are S3_*. It must run before the engine starts.
//
// For the AUTH_* settings a missing _FILE reads as unset, like the optional
// keys of the auth Secret: without any credential the server refuses to start.
// For the catalog and storage credentials a missing file is an error, as a
// missing key of a required Secret was. Any other read error, and setting
// both forms (an empty variable counts as unset), is a configuration error.
func loadSecrets() (map[string]string, error) {
	out := make(map[string]string, len(secretEnvNames))
	for _, name := range secretEnvNames {
		v, err := secretValue(name)
		if err != nil {
			return nil, err
		}
		out[name] = v
	}
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); strings.HasPrefix(name, "AWS_") {
			_ = os.Unsetenv(name)
		}
	}
	return out, nil
}

func secretValue(name string) (string, error) {
	path, fromFile := os.LookupEnv(name + "_FILE")
	value, fromEnv := os.LookupEnv(name)
	fromEnv = fromEnv && value != ""
	_ = os.Unsetenv(name)
	switch {
	case fromFile && fromEnv:
		return "", fmt.Errorf("%s and %s_FILE are both set; set one", name, name)
	case !fromFile:
		return value, nil
	case path == "":
		return "", nil
	}
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) && strings.HasPrefix(name, "AUTH_") {
		return "", nil
	}
	if err != nil {
		// The error names the path and the cause, never the content.
		return "", fmt.Errorf("%s_FILE: %w", name, err)
	}
	// Editors and `echo` end a file with a newline that is not part of the
	// value.
	return strings.TrimRight(string(b), "\r\n"), nil
}

// setReadOnlyCatalogClient gives the read-only instance its own catalog client
// (READ_ONLY_ICEBERG_CLIENT_ID/SECRET), so that the catalog refuses its writes
// too. Both or neither: half a client is a mistake to report rather than a
// reason to fall back to the main instance's read-write client. With read-only
// sessions off it is ignored with a warning: no read-only instance runs, so
// nothing can fall back, and the read-write engine must not go down because
// an optional read-only token is missing.
func setReadOnlyCatalogClient(cfg *config.Config, secrets map[string]string) error {
	id, secret := secrets["READ_ONLY_ICEBERG_CLIENT_ID"], secrets["READ_ONLY_ICEBERG_CLIENT_SECRET"]
	switch {
	case id == "" && secret == "":
		return nil
	case id == "" || secret == "":
		return errors.New("READ_ONLY_ICEBERG_CLIENT_ID and READ_ONLY_ICEBERG_CLIENT_SECRET must be set together")
	case cfg.IcebergEndpoint == "":
		return errors.New("READ_ONLY_ICEBERG_CLIENT_ID is set but ICEBERG_ENDPOINT is not")
	}
	if cfg.ReadOnly == nil {
		slog.Warn("READ_ONLY_ICEBERG_CLIENT_ID is set but read-only sessions are off (no AUTH_READONLY_TOKENS, AUTH_READONLY_USERS or READ_ONLY_SESSIONS); ignored")
		return nil
	}
	cfg.ReadOnly.IcebergClientID, cfg.ReadOnly.IcebergClientSecret = id, secret
	return nil
}

// readOnlyCatalogClientRefresher reads the read-only catalog client again
// from its files, for a read-only engine whose boot is retried: a Secret
// corrected after the start reaches it without a restart. Nil unless both
// come from files; a value from the environment cannot change.
func readOnlyCatalogClientRefresher() func() (id, secret string, err error) {
	idPath := os.Getenv("READ_ONLY_ICEBERG_CLIENT_ID_FILE")
	secretPath := os.Getenv("READ_ONLY_ICEBERG_CLIENT_SECRET_FILE")
	if idPath == "" || secretPath == "" {
		return nil
	}
	read := func(name, path string) (string, error) {
		b, err := os.ReadFile(path)
		if err != nil {
			// The path and the cause, never the content.
			return "", fmt.Errorf("%s_FILE: %w", name, err)
		}
		return strings.TrimRight(string(b), "\r\n"), nil
	}
	return func() (string, string, error) {
		id, err := read("READ_ONLY_ICEBERG_CLIENT_ID", idPath)
		if err != nil {
			return "", "", err
		}
		secret, err := read("READ_ONLY_ICEBERG_CLIENT_SECRET", secretPath)
		if err != nil {
			return "", "", err
		}
		if id == "" || secret == "" {
			return "", "", errors.New("READ_ONLY_ICEBERG_CLIENT_ID and READ_ONLY_ICEBERG_CLIENT_SECRET must be set together")
		}
		return id, secret, nil
	}
}
