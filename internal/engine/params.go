//go:build duckdb_arrow

package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/duckdb/duckdb-go/v2/mapping"
)

// Param is a parameter of a statement, as DuckDB resolved it.
type Param struct {
	Name string // "1", "2", … for ?, the identifier for $name
	// Type is TYPE_INVALID when the SQL does not determine it: SELECT ?, or a
	// parameter that DuckDB casts to two types, as CAST(? AS BIGINT) compared
	// with a DECIMAL. Others after it in the same clause are then often
	// TYPE_INVALID too, whatever they are compared with.
	Type duckdb.Type
	// Width and Scale are set for TYPE_DECIMAL only.
	Width, Scale uint8
}

var errNotDuckDBStmt = errors.New("connection did not return a DuckDB statement")

// DescribeParams lists the parameters of query without running any of it.
// Multi-statement SQL is refused; see [ArrowConn.statementType] for why this
// uses the driver's plain Prepare.
func (ac *ArrowConn) DescribeParams(ctx context.Context, query string) ([]Param, duckdb.StmtType, error) {
	if err := ctx.Err(); err != nil {
		return nil, duckdb.STATEMENT_TYPE_INVALID, err
	}
	prepared, err := ac.conn.Prepare(query)
	if err != nil {
		return nil, duckdb.STATEMENT_TYPE_INVALID, err
	}
	defer func() { _ = prepared.Close() }()
	stmt, ok := prepared.(*duckdb.Stmt)
	if !ok {
		return nil, duckdb.STATEMENT_TYPE_INVALID, errNotDuckDBStmt
	}

	stmtType, err := stmt.StatementType()
	if err != nil {
		return nil, duckdb.STATEMENT_TYPE_INVALID, err
	}
	params := make([]Param, stmt.NumInput())
	for i := range params {
		p := &params[i]
		if p.Name, err = stmt.ParamName(i + 1); err != nil {
			return nil, stmtType, err
		}
		if p.Type, err = stmt.ParamType(i + 1); err != nil {
			return nil, stmtType, err
		}
		if p.Type == duckdb.TYPE_DECIMAL {
			if p.Width, p.Scale, err = decimalParam(stmt, i+1); err != nil {
				return nil, stmtType, err
			}
		}
	}
	return params, stmtType, nil
}

// decimalParam returns the width and scale of the DECIMAL parameter n (1-based).
//
// duckdb-go exports a parameter's type id but not its logical type, so this
// takes the statement handle from the driver's private field. The field is
// checked, not assumed: a driver that renames it gives an error here, and
// TestDescribeParams fails.
func decimalParam(stmt *duckdb.Stmt, n int) (width, scale uint8, err error) {
	field := reflect.ValueOf(stmt).Elem().FieldByName("preparedStmt")
	if !field.IsValid() || field.Type() != reflect.TypeFor[*mapping.PreparedStatement]() || field.IsNil() {
		return 0, 0, fmt.Errorf("parameter %d: duckdb-go no longer exposes the statement handle", n)
	}
	lt := mapping.ParamLogicalType(*(*mapping.PreparedStatement)(field.UnsafePointer()), mapping.IdxT(n))
	defer mapping.DestroyLogicalType(&lt)
	return mapping.DecimalWidth(lt), mapping.DecimalScale(lt), nil
}

// ColumnNames returns the names of the columns query returns, as running it
// names them, without running any of it. A schema probe can't tell them: it
// wraps the query in a subquery, and DuckDB renames duplicate names there
// (SELECT 1 AS a, 2 AS a comes back as a, a_1). Nil when DuckDB can't say,
// as for a column of undecided type.
func (ac *ArrowConn) ColumnNames(ctx context.Context, query string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prepared, err := ac.conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	defer func() { _ = prepared.Close() }()
	stmt, ok := prepared.(*duckdb.Stmt)
	if !ok {
		return nil, errNotDuckDBStmt
	}
	n, err := stmt.ColumnCount()
	if err != nil {
		return nil, err
	}
	names := make([]string, n)
	for i := range names {
		if names[i], err = stmt.ColumnName(i); err != nil {
			return nil, err
		}
	}
	return names, nil
}
