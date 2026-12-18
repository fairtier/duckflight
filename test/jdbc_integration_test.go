//go:build duckdb_arrow && sqlalchemy_integration

package duckflight_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// testCacheDir is where test downloads are kept between runs:
// $DUCKFLIGHT_TEST_CACHE, or duckflight-test in the user cache directory.
func testCacheDir() (string, error) {
	if dir := os.Getenv("DUCKFLIGHT_TEST_CACHE"); dir != "" {
		return dir, nil
	}
	dir, err := os.UserCacheDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "duckflight-test"), nil
}

// jdbcDriverJar returns the path of the pinned driver jar. A cached copy is
// used only if its checksum matches; otherwise the jar is downloaded, with
// retries that respect Maven Central's rate limiting, and checked before it
// replaces the cached copy.
func jdbcDriverJar(ctx context.Context) (string, error) {
	dir, err := testCacheDir()
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, "flight-sql-jdbc-driver-"+jdbcDriverVersion+".jar")
	if data, err := os.ReadFile(path); err == nil && sha256Hex(data) == jdbcDriverSHA256 {
		return path, nil
	}
	url := "https://repo1.maven.org/maven2/org/apache/arrow/flight-sql-jdbc-driver/" +
		jdbcDriverVersion + "/flight-sql-jdbc-driver-" + jdbcDriverVersion + ".jar"
	var data []byte
	for attempt, delay := 1, 5*time.Second; ; attempt, delay = attempt+1, delay*2 {
		var retryAfter time.Duration
		var retry bool
		data, retry, retryAfter, err = download(ctx, url)
		if err == nil || !retry || attempt == 5 {
			break
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(max(delay, min(retryAfter, time.Minute))):
		}
	}
	if err != nil {
		return "", fmt.Errorf("download %s: %w", url, err)
	}
	if got := sha256Hex(data); got != jdbcDriverSHA256 {
		return "", fmt.Errorf("%s: sha256 %s, want %s", url, got, jdbcDriverSHA256)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(dir, ".jar-*")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.Remove(tmp.Name()) }()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return "", err
	}
	if err := tmp.Close(); err != nil {
		return "", err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return "", err
	}
	return path, nil
}

// download fetches url, giving up after two minutes so that a stalled
// connection is retried rather than using up the test's time. It says whether
// a failure is worth retrying (a network error or timeout, 429 or a server
// error) and how long the server asked the client to wait, if it said.
func download(ctx context.Context, url string) (data []byte, retry bool, retryAfter time.Duration, err error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, false, 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, true, 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		if secs, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil {
			retryAfter = time.Duration(secs) * time.Second
		}
		retry = resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		return nil, retry, retryAfter, fmt.Errorf("%s", resp.Status)
	}
	data, err = io.ReadAll(resp.Body)
	return data, true, 0, err
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

//go:embed java/JdbcParameters.java
var javaJdbcParameters string

// TestJDBCParameters runs java/JdbcParameters.java with the real JDBC driver:
// it converts values to the parameter types the server describes, which no
// other client does.
func (s *SQLAlchemySuite) TestJDBCParameters() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	jar, err := jdbcDriverJar(ctx)
	s.Require().NoError(err, "JDBC driver")

	entrypoint := `set -eu
cd /tests
java --add-opens=java.base/java.nio=ALL-UNNAMED -cp driver.jar JdbcParameters.java
`

	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image: "eclipse-temurin:21-jdk",
		HostConfigModifier: func(hc *container.HostConfig) {
			hc.NetworkMode = "host"
		},
		Env: map[string]string{
			"DUCKFLIGHT_PORT":     strconv.Itoa(s.port),
			"DUCKFLIGHT_USER":     testAuthUser,
			"DUCKFLIGHT_PASSWORD": testAuthPass,
			// Away from UTC, where a time zone mistake would not show.
			"TZ": "Europe/Prague",
		},
		Files: []testcontainers.ContainerFile{{
			Reader:            strings.NewReader(javaJdbcParameters),
			ContainerFilePath: "/tests/JdbcParameters.java",
			FileMode:          0o644,
		}, {
			HostFilePath:      jar,
			ContainerFilePath: "/tests/driver.jar",
			FileMode:          0o644,
		}},
		Entrypoint: []string{"bash", "-c", entrypoint},
		WaitingFor: wait.ForExit().WithExitTimeout(8 * time.Minute),
		Started:    true,
	})
	s.Require().NoError(err, "start JDBC container")
	defer func() { _ = c.Terminate(context.Background()) }()

	state, err := c.State(ctx)
	s.Require().NoError(err)
	if logs, logErr := c.Logs(ctx); logErr == nil {
		var buf bytes.Buffer
		_, _ = io.Copy(&buf, logs)
		_ = logs.Close()
		s.T().Logf("--- JDBC container logs ---\n%s", buf.String())
	}
	s.Equal(0, state.ExitCode, "JDBC checks failed (exit %d)", state.ExitCode)
}
