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
// system, and an answer of true therefore means a catalog entry. That holds
// only on a locked-down instance: call it on the read-only one, which always
// is (on one that can read local files the probe would open the file, and
// return no row).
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
	switch {
	case err == nil:
		_ = rows.Close()
		return true, nil
	case ctx.Err() != nil:
		return false, ctx.Err()
	case bindsNothing(err):
		return false, nil
	}
	// Anything else (the catalog answered with an error, a view's own body
	// failed to bind) is not an answer: the caller cannot tell, and refuses.
	return false, err
}

// bindsNothing reports whether err is DuckDB saying the name binds to no
// catalog entry: the catalog miss itself, or what a replacement scan of the
// joined name says on a locked-down instance (no access, no such file, no
// reader for the type).
func bindsNothing(err error) bool {
	msg := err.Error()
	for _, s := range []string{
		"Catalog Error: Table with name",
		"Catalog Error: Table Function with name",
		"does not exist",
		"file system operations are disabled by configuration",
		"No files found that match the pattern",
		"No extension found that is capable of reading",
	} {
		if strings.Contains(msg, s) {
			return true
		}
	}
	return false
}
