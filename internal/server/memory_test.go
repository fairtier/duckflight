//go:build duckdb_arrow

package server_test

import (
	"context"
	"testing"

	"github.com/fairtier/duckflight/internal/config"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Over its share, a query gets an error its author can act on. DuckDB's own
// text recommends raising the limit that keeps the server alive.
func TestQueryOverMemoryLimitGetsUsefulError(t *testing.T) {
	ctx := context.Background()
	client, other := newMultiStatementClients(t, true, 2, func(cfg *config.Config) {
		cfg.MemoryLimit, cfg.TempDirectory, cfg.TempMaxMiB = "64MB", t.TempDir(), 8
	})

	_, err := queryString(ctx, client, `SELECT max(m) FROM (
		SELECT m, row_number() OVER (ORDER BY m) AS n
		FROM (SELECT md5(range::VARCHAR) AS m FROM range(3000000))) WHERE n > 0`)
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "%v", err)
	require.Contains(t, err.Error(), "filter the data earlier")
	require.NotContains(t, err.Error(), "temp_directory")

	got, err := queryString(ctx, other, "SELECT 'still here'")
	require.NoError(t, err)
	require.Equal(t, "still here", got)
}
