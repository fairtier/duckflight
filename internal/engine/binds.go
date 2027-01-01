//go:build duckdb_arrow

package engine

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"strings"

	"github.com/duckdb/duckdb-go/v2"
)

// BindsTable reports whether the qualified name parts (catalog, schema,
// table; two or three of them) names a table or view on this connection,
// the way a statement's FROM would bind it: it prepares and runs
// `SELECT 1 FROM "a"."b" LIMIT 0`, which reads no rows. A name that binds to
// nothing falls through to DuckDB's replacement scans and is reported as not
// a table whatever they do: on a locked-down instance they fail on the file
// system, and an answer of true therefore means a catalog entry. That holds
// only on a locked-down instance: call it on the read-only one, which always
// is (on one that can read local files the probe would open the file, and
// return no row).
//
// A view whose own body fails to bind (it reads a table dropped since) fails
// the probe with the very errors a missing name does: DuckDB 2.0.1 reports
// `Table with name t does not exist!` for the table inside the view, a
// Catalog error like a miss of the name itself. So a failed probe is not
// classified by its error alone: [namesView] asks the catalog whether the
// name is a view, without binding it, and a view is reported as a table.
// The statement then runs and fails with the view's own bind error, as it
// would for a view not named like a file, instead of being refused as naming
// nothing.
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
	if err == nil {
		_ = rows.Close()
		return true, nil
	}
	if ctx.Err() != nil {
		return false, ctx.Err()
	}
	view, lerr := namesView(ctx, queryer, parts)
	switch {
	case ctx.Err() != nil:
		return false, ctx.Err()
	case lerr != nil:
		// The catalog cannot say whether it is a view: the caller cannot
		// tell, and refuses. Both errors are kept.
		return false, errors.Join(err, lerr)
	case view:
		return true, nil
	case bindsNothing(err):
		return false, nil
	}
	// Anything else (the catalog answered with an error, a table's metadata
	// could not be read) is not an answer: the caller cannot tell, and
	// refuses.
	return false, err
}

// namesView reports whether a view in the catalog may be what parts names,
// looked up in duckdb_views(), which lists views without binding them. It
// matches the candidates the binder tries, case-insensitively: a three-part
// name is catalog, schema, view; a two-part one is a schema of any catalog,
// or a catalog (any of its schemas), then the view. The two-part match is
// wider than the binder's search path and default schema, so a view it finds
// may not be the one the binder would bind: the statement then falls through
// to a replacement scan, which the locked-down instance refuses on the file
// system. Only views are looked up: a table has no body that could fail to
// bind, and duckdb_tables() loads every table of an Iceberg catalog to count
// its columns, where duckdb_views() lists names. It still lists every view of
// every attached catalog (a table function takes no filter): on a REST
// catalog a request per namespace, on every failed probe. A catalog that
// cannot list its views makes every miss answer "cannot tell".
func namesView(ctx context.Context, queryer driver.QueryerContext, parts []string) (bool, error) {
	q := `SELECT 1 FROM duckdb_views() WHERE lower(view_name) = lower($1)` +
		` AND (lower(schema_name) = lower($2) OR lower(database_name) = lower($2)) LIMIT 1`
	args := []driver.NamedValue{{Ordinal: 1, Value: parts[1]}, {Ordinal: 2, Value: parts[0]}}
	if len(parts) == 3 {
		q = `SELECT 1 FROM duckdb_views() WHERE lower(view_name) = lower($1)` +
			` AND lower(schema_name) = lower($2) AND lower(database_name) = lower($3) LIMIT 1`
		args = []driver.NamedValue{{Ordinal: 1, Value: parts[2]}, {Ordinal: 2, Value: parts[1]}, {Ordinal: 3, Value: parts[0]}}
	}
	rows, err := queryer.QueryContext(ctx, q, args)
	if err != nil {
		return false, err
	}
	defer func() { _ = rows.Close() }()
	switch err := rows.Next([]driver.Value{nil}); {
	case err == nil:
		return true, nil
	case errors.Is(err, io.EOF):
		return false, nil
	default:
		return false, err
	}
}

// bindsNothing reports whether err, from the probe of a name that is not a
// view, is DuckDB saying the name binds to no catalog entry. It goes by the
// error's type, not its text: the catalog miss itself is a Catalog error (no
// such table, schema or catalog), and what a replacement scan of the joined
// name fails with on a locked-down instance is a Permission error (file
// system access is disabled) or an Autoload or Missing Extension one (the
// reader for the file type is not loaded and cannot be). Anything else, an
// IO or HTTP error from the catalog or a table's storage above all, is not
// an answer. That includes a replacement scan's "No files found" (an IO
// error), which only a working directory inside the allowed directories
// reaches: it is told from a lake outage by nothing but its text. One table
// does fail with one of these: a lake table whose
// metadata lies outside the allowed directories is refused with Permission,
// and reported as naming nothing; this instance cannot read it either way.
func bindsNothing(err error) bool {
	var de *duckdb.Error
	if !errors.As(err, &de) {
		return false
	}
	switch de.Type {
	case duckdb.ErrorTypeCatalog, duckdb.ErrorTypePermission,
		duckdb.ErrorTypeAutoLoad, duckdb.ErrorTypeMissingExtension:
		return true
	}
	return false
}
