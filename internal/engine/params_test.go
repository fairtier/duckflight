//go:build duckdb_arrow

package engine

import (
	"context"
	"testing"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/stretchr/testify/require"
)

func TestDescribeParams(t *testing.T) {
	ctx := context.Background()
	ac, err := newTestEngine(t).Pool.Acquire(ctx)
	require.NoError(t, err)
	_, err = ac.ExecContext(ctx, "CREATE TABLE p (i INTEGER, v VARCHAR, d DECIMAL(18,3))")
	require.NoError(t, err)

	for _, tc := range []struct {
		query    string
		params   []Param
		stmtType duckdb.StmtType
	}{
		{
			"INSERT INTO p VALUES (?, ?, ?)",
			[]Param{{Name: "1", Type: duckdb.TYPE_INTEGER}, {Name: "2", Type: duckdb.TYPE_VARCHAR}, {"3", duckdb.TYPE_DECIMAL, 18, 3}},
			duckdb.STATEMENT_TYPE_INSERT,
		},
		{"UPDATE p SET v = $name", []Param{{Name: "name", Type: duckdb.TYPE_VARCHAR}}, duckdb.STATEMENT_TYPE_UPDATE},
		// In the order in which values are bound, not the order in the text.
		{
			"SELECT $2::INTEGER, $1::VARCHAR",
			[]Param{{Name: "1", Type: duckdb.TYPE_VARCHAR}, {Name: "2", Type: duckdb.TYPE_INTEGER}},
			duckdb.STATEMENT_TYPE_SELECT,
		},
		// Nothing after an unknown type is resolved.
		{
			"SELECT * FROM p WHERE i = ? AND (? IS NULL OR i = ?)",
			[]Param{{Name: "1", Type: duckdb.TYPE_INTEGER}, {Name: "2"}, {Name: "3"}},
			duckdb.STATEMENT_TYPE_SELECT,
		},
		{"SELECT '?'", []Param{}, duckdb.STATEMENT_TYPE_SELECT},
	} {
		params, stmtType, err := ac.DescribeParams(ctx, tc.query)
		require.NoError(t, err, tc.query)
		require.Equal(t, tc.params, params, tc.query)
		require.Equal(t, tc.stmtType, stmtType, tc.query)
	}

	_, _, err = ac.DescribeParams(ctx, "INSERT INTO p (i) VALUES (1); SELECT ?")
	require.Error(t, err)
	n, _, err := ac.DescribeParams(ctx, "INSERT INTO p (i) VALUES (1)")
	require.NoError(t, err)
	require.Empty(t, n)
	affected, err := ac.ExecContext(ctx, "DELETE FROM p")
	require.NoError(t, err)
	require.Zero(t, affected, "describing ran a statement")
}
