//go:build duckdb_arrow && sqlalchemy_integration

package duckflight_test

import (
	"bytes"
	"context"
	_ "embed"
	"io"
	"strconv"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// The Arrow Flight SQL JDBC driver that the test runs, from Maven Central.
const (
	jdbcDriverVersion = "20.0.0"
	jdbcDriverSHA256  = "dcab7a551324d02bda3ebf2e4e5e29ec62f40d12eb561b8991e144a6bcc7a2a9"
)

//go:embed java/JdbcParameters.java
var javaJdbcParameters string

// TestJDBCParameters runs java/JdbcParameters.java with the real JDBC driver:
// it converts values to the parameter types the server describes, which no
// other client does.
func (s *SQLAlchemySuite) TestJDBCParameters() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	entrypoint := `set -eu
cd /tests
curl -fsSL --retry 3 -o driver.jar https://repo1.maven.org/maven2/org/apache/arrow/flight-sql-jdbc-driver/` +
		jdbcDriverVersion + `/flight-sql-jdbc-driver-` + jdbcDriverVersion + `.jar
echo '` + jdbcDriverSHA256 + `  driver.jar' | sha256sum -c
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
