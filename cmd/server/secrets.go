package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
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
