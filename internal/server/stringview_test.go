//go:build duckdb_arrow

package server_test

import (
	"context"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/fairtier/duckflight/internal/config"
	"github.com/stretchr/testify/require"
)

// TestTablesWithSchemaAnyStringLayout pins that GetTables with schemas works
// whatever Arrow string layout the client's session makes DuckDB produce. The
// stream goroutine asserted *array.String, and a client that had set
// produce_arrow_string_view (or arrow_large_buffer_size) on its own session
// crashed the whole process with a panic no middleware could recover.
func TestTablesWithSchemaAnyStringLayout(t *testing.T) {
	for _, setting := range []string{
		"SET produce_arrow_string_view = true",
		"SET arrow_large_buffer_size = true",
	} {
		t.Run(setting, func(t *testing.T) {
			// Only an unrestricted instance takes a client's SET.
			client, _ := newMultiStatementClients(t, true, 2, func(c *config.Config) { c.Unrestricted = true })
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, err := client.ExecuteUpdate(ctx, "CREATE TEMP TABLE layout_t (a VARCHAR, b INT)")
			require.NoError(t, err)
			_, err = client.ExecuteUpdate(ctx, setting)
			require.NoError(t, err)

			name := "layout_t"
			info, err := client.GetTables(ctx, &flightsql.GetTablesOpts{TableNameFilterPattern: &name, IncludeSchema: true})
			require.NoError(t, err)
			rdr, err := client.DoGet(ctx, info.Endpoint[0].Ticket)
			require.NoError(t, err)
			defer rdr.Release()
			var rows int64
			for rdr.Next() {
				rows += rdr.RecordBatch().NumRows()
			}
			require.NoError(t, rdr.Err())
			require.EqualValues(t, 1, rows)
		})
	}
}
