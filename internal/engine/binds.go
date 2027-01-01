//go:build duckdb_arrow

package engine

import (
	"context"
	"database/sql/driver"
	"strings"
)

// BindsTable reports whether the qualified name parts (catalog, schema,
// table; two or three of them) binds to a table or view on this connection,
// the way a statement's FROM would bind it: it prepares and runs
// `SELECT 1 FROM "a"."b" LIMIT 0`, which reads no rows. A name that binds to
// nothing falls through to DuckDB's replacement scans and is reported as not
// a table whatever they do: on a locked-down instance they fail on the file
// system, and an answer of true therefore means a catalog entry. The probe
// is meant for the read-only instance, which is always locked down; on one
// that can read local files it would open the file (and return no row).
func (ac *ArrowConn) BindsTable(ctx context.Context, parts []string) (bool, error) {
	if len(parts) < 2 || len(parts) > 3 {
		return false, nil
	}
	queryer, ok := ac.conn.(driver.QueryerContext)
	if !ok {
		return false, errNoQueryer
	}
	quoted := make([]string, len(parts))
	for i, p := range parts {
		quoted[i] = `"` + strings.ReplaceAll(p, `"`, `""`) + `"`
	}
	rows, err := queryer.QueryContext(ctx, "SELECT 1 FROM "+strings.Join(quoted, ".")+" LIMIT 0", nil)
	if err != nil {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, nil
	}
	_ = rows.Close()
	return true, nil
}
