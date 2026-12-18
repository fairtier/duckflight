//go:build duckdb_arrow

package duckflight_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/minio"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// lakeStack is an Iceberg lake in containers: Lakekeeper over PostgreSQL,
// with its warehouse in a Silo (MinIO) bucket. It runs without auth and
// without credential vending, so DuckFlight brings its own S3 keys.
type lakeStack struct {
	network     *testcontainers.DockerNetwork
	postgresC   *postgres.PostgresContainer
	minioC      *minio.MinioContainer
	migrateC    testcontainers.Container
	lakekeeperC testcontainers.Container
	catalogURL  string
	warehouseID string
	// s3Endpoint is host:port of the bucket's server, for S3Endpoint.
	s3Endpoint string
}

// startLakeStack starts the lake and fails t if it doesn't come up. It is
// terminated when t's test ends, including when the setup fails halfway.
func startLakeStack(t *testing.T) *lakeStack {
	t.Helper()
	ctx := context.Background()
	req := require.New(t)
	l := &lakeStack{}
	t.Cleanup(l.terminate)

	// 1. Docker network
	nw, err := network.New(ctx)
	req.NoError(err)
	l.network = nw

	// 2. PostgreSQL (via module)
	l.postgresC, err = postgres.Run(
		ctx,
		"postgres:17",
		postgres.WithDatabase(pgDB),
		postgres.WithUsername(pgUser),
		postgres.WithPassword(pgPassword),
		network.WithNetwork([]string{"postgres"}, nw),
	)
	req.NoError(err)

	// 3. Object storage: Silo, the community continuation of the MinIO
	// server on its last Apache-2.0 lineage, run through the MinIO module
	// (its entrypoint maps the module's `server /data` onto `silo`).
	//
	// Not MinIO itself: `minio/minio` on Docker Hub answers anonymous pulls
	// with 401 since 2026-09, and quay.io's `quay.io/minio/minio` and
	// `quay.io/minio/mc` followed, so both images failed every test in this
	// suite with "unauthorized". Pinned, because an unpinned tag is how a
	// test starts failing without anything in this repo changing.
	l.minioC, err = minio.Run(
		ctx,
		siloImage,
		minio.WithUsername(minioUser),
		minio.WithPassword(minioPassword),
		network.WithNetwork([]string{"minio"}, nw),
		// The module waits for /minio/health/live, which answers before the
		// server has initialized its object layer and IAM; a client that
		// comes in between gets "Server not initialized yet". Wait instead
		// for the exact thing the next step needs: the server answering S3
		// requests with the root credentials.
		testcontainers.WithWaitStrategyAndDeadline(2*time.Minute,
			wait.ForHTTP("/minio/health/cluster").WithPort("9000").
				WithStartupTimeout(2*time.Minute),
			wait.ForExec([]string{"mcli", "alias", "set", "local", "http://127.0.0.1:9000", minioUser, minioPassword}).
				WithStartupTimeout(2*time.Minute).
				WithPollInterval(250*time.Millisecond),
		),
	)
	req.NoError(err)

	// Create the bucket with the client Silo bundles, rather than a separate
	// client image. The alias was set by the wait strategy above.
	code, out, err := l.minioC.Exec(ctx, []string{"mcli", "mb", "--ignore-existing", "local/" + minioBucket})
	req.NoError(err)
	if code != 0 {
		msg, _ := io.ReadAll(out)
		req.Failf("bucket creation failed", "exit %d: %s", code, msg)
	}

	// Get MinIO container IP — reachable from both host (Docker bridge) and containers.
	minioInspect, err := l.minioC.Inspect(ctx)
	req.NoError(err)
	minioIP := minioInspect.NetworkSettings.Networks[nw.Name].IPAddress
	req.True(minioIP.IsValid(), "could not determine MinIO container IP")
	minioEndpoint := fmt.Sprintf("http://%s:9000", minioIP)
	l.s3Endpoint = net.JoinHostPort(minioIP.String(), "9000")

	// 4. Lakekeeper migrate (one-shot)
	pgConnStr := fmt.Sprintf("postgresql://%s:%s@postgres:5432/%s", pgUser, pgPassword, pgDB)
	l.migrateC, err = testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:    "quay.io/lakekeeper/catalog:latest-main",
		Networks: []string{nw.Name},
		Env: map[string]string{
			"LAKEKEEPER__PG_DATABASE_URL_READ":  pgConnStr,
			"LAKEKEEPER__PG_DATABASE_URL_WRITE": pgConnStr,
		},
		Cmd:        []string{"migrate"},
		WaitingFor: wait.ForExit().WithExitTimeout(60 * time.Second),
		Started:    true,
	})
	req.NoError(err)

	// 5. Lakekeeper serve
	l.lakekeeperC, err = testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Image:        "quay.io/lakekeeper/catalog:latest-main",
		ExposedPorts: []string{"8181/tcp"},
		Networks:     []string{nw.Name},
		NetworkAliases: map[string][]string{
			nw.Name: {"lakekeeper"},
		},
		Env: map[string]string{
			"LAKEKEEPER__PG_DATABASE_URL_READ":  pgConnStr,
			"LAKEKEEPER__PG_DATABASE_URL_WRITE": pgConnStr,
		},
		Cmd:        []string{"serve"},
		WaitingFor: wait.ForHTTP("/health").WithPort("8181/tcp").WithStartupTimeout(60 * time.Second),
		Started:    true,
	})
	req.NoError(err)

	catalogHost, err := l.lakekeeperC.Host(ctx)
	req.NoError(err)
	catalogPort, err := l.lakekeeperC.MappedPort(ctx, "8181/tcp")
	req.NoError(err)
	catalogBase := fmt.Sprintf("http://%s:%s", catalogHost, catalogPort.Port())
	l.catalogURL = catalogBase + "/catalog"

	// 6. Bootstrap Lakekeeper
	httpPost(t, catalogBase+"/management/v1/bootstrap", map[string]any{
		"accept-terms-of-use": true,
	})

	// 7. Create warehouse with S3-compat storage profile pointing to MinIO.
	// No credential vending (sts-enabled=false, remote-signing-enabled=false):
	// DuckDB must supply its own S3 credentials.
	whResp := httpPost(t, catalogBase+"/management/v1/warehouse", map[string]any{
		"warehouse-name": warehouseName,
		"storage-profile": map[string]any{
			"type":                   "s3",
			"bucket":                 minioBucket,
			"endpoint":               minioEndpoint,
			"region":                 "local-01",
			"path-style-access":      true,
			"flavor":                 "s3-compat",
			"sts-enabled":            false,
			"remote-signing-enabled": false,
		},
		"storage-credential": map[string]any{
			"type":                  "s3",
			"credential-type":       "access-key",
			"aws-access-key-id":     minioUser,
			"aws-secret-access-key": minioPassword,
		},
	})
	var whResult struct {
		WarehouseID string `json:"warehouse-id"`
	}
	req.NoError(json.Unmarshal(whResp, &whResult))
	req.NotEmpty(whResult.WarehouseID, "warehouse-id missing from response")
	l.warehouseID = whResult.WarehouseID

	// 8. Deliberately no `default` namespace: nothing in a real deployment
	// creates one, and a suite that pre-created it hid the bug
	// TestIceberg_MissingTableKeepsPoolAlive guards. DuckFlight creates it.
	return l
}

// terminate stops what startLakeStack started, whatever got that far. It
// is safe to call more than once.
func (l *lakeStack) terminate() {
	if l == nil {
		return
	}
	ctx := context.Background()
	if l.lakekeeperC != nil {
		_ = l.lakekeeperC.Terminate(ctx)
		l.lakekeeperC = nil
	}
	if l.migrateC != nil {
		_ = l.migrateC.Terminate(ctx)
		l.migrateC = nil
	}
	if l.minioC != nil {
		_ = l.minioC.Terminate(ctx)
		l.minioC = nil
	}
	if l.postgresC != nil {
		_ = l.postgresC.Terminate(ctx)
		l.postgresC = nil
	}
	if l.network != nil {
		_ = l.network.Remove(ctx)
		l.network = nil
	}
}

func httpPost(t *testing.T, url string, body any) []byte {
	t.Helper()
	data, err := json.Marshal(body)
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(data))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	respBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.True(t, resp.StatusCode >= 200 && resp.StatusCode < 300,
		"POST %s returned %d: %s", url, resp.StatusCode, string(respBody))
	return respBody
}
