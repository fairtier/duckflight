//go:build duckdb_arrow

package server

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/fairtier/duckflight/internal/engine"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Parameter description.
//
// The Arrow JDBC driver can bind nothing without it: it has exactly the
// parameters that the server describes, and it converts every value to the
// described Arrow type before sending it. So the types below are not the ones
// DuckDB would export for a column. They are the ones that the driver fills in
// without failing or changing the value:
//
//   - integers as int64, because the driver cuts a long to the described width
//     without an error,
//   - DECIMAL and HUGEINT as float64, because for an Arrow decimal the driver
//     takes only a BigDecimal of exactly the described scale,
//   - timestamps and times in milliseconds, because the driver writes
//     milliseconds whatever unit is described,
//   - TIMESTAMPTZ as text, because for a timestamp the driver sends the local
//     wall-clock time without its zone: east or west of UTC, the value would be
//     hours off and nothing would fail. Text with an offset is exact.
//
// Clients that send their own types (ADBC) are not affected: a value is
// converted back only when its field carries paramTypeKey, which means that the
// client built its batch from our description.
//
// Other clients are not told anything. Go's database/sql over ADBC would insist
// on exactly the described Go type, where it otherwise sends what it is given.

// jdbcUserAgent starts the gRPC user agent of the Arrow Flight SQL JDBC driver
// since 19.0.0. Older drivers, and drivers behind a proxy that replaces the
// header, are not recognized; they get no description, as any other client.
const jdbcUserAgent = "JDBC Flight SQL Driver"

// isJDBCDriver reports whether the request comes from the Arrow JDBC driver.
func isJDBCDriver(ctx context.Context) bool {
	md, _ := metadata.FromIncomingContext(ctx)
	agent := md.Get("user-agent")
	return len(agent) > 0 && strings.HasPrefix(agent[0], jdbcUserAgent)
}

// paramTypeKey is the field metadata that names the DuckDB type of a described
// parameter.
const paramTypeKey = "duckflight.parameter_type"

// maxFloatInt is 2^53: a float64 holds every whole number up to it.
const maxFloatInt = 1 << 53

// describeParams returns the Flight SQL parameter schema of query and the
// values to bind for its schema probe. Both are nil when it has no parameters.
func describeParams(ctx context.Context, ac *engine.ArrowConn, query string) (schema *arrow.Schema, probe []any, isQuery bool, err error) {
	// Every parameter syntax has one of these, so other statements don't pay
	// for another prepare.
	if !strings.ContainsAny(query, "?$") {
		return nil, nil, false, nil
	}
	params, stmtType, err := ac.DescribeParams(ctx, query)
	if err != nil || len(params) == 0 {
		return nil, nil, false, err
	}

	fields := make([]arrow.Field, len(params))
	probe = make([]any, len(params))
	for i, p := range params {
		dt, name := paramArrowType(p)
		fields[i] = arrow.Field{Name: p.Name, Type: dt, Nullable: true}
		if name != "" {
			fields[i].Metadata = arrow.MetadataFrom(map[string]string{paramTypeKey: name})
		}
		if p.Type == duckdb.TYPE_INVALID {
			probe[i] = "" // described as text, so the result is that of a text
		}
	}
	isQuery = stmtType == duckdb.STATEMENT_TYPE_SELECT || stmtType == duckdb.STATEMENT_TYPE_EXPLAIN
	return arrow.NewSchema(fields, nil), probe, isQuery, nil
}

// paramArrowType returns the Arrow type that describes p and, for a type that
// [restoreParam] has to convert back, its name.
func paramArrowType(p engine.Param) (dt arrow.DataType, name string) {
	switch p.Type {
	case duckdb.TYPE_BOOLEAN:
		return arrow.FixedWidthTypes.Boolean, ""
	case duckdb.TYPE_TINYINT:
		return arrow.PrimitiveTypes.Int64, "TINYINT"
	case duckdb.TYPE_SMALLINT:
		return arrow.PrimitiveTypes.Int64, "SMALLINT"
	case duckdb.TYPE_INTEGER:
		return arrow.PrimitiveTypes.Int64, "INTEGER"
	case duckdb.TYPE_UTINYINT:
		return arrow.PrimitiveTypes.Int64, "UTINYINT"
	case duckdb.TYPE_USMALLINT:
		return arrow.PrimitiveTypes.Int64, "USMALLINT"
	case duckdb.TYPE_UINTEGER:
		return arrow.PrimitiveTypes.Int64, "UINTEGER"
	case duckdb.TYPE_BIGINT:
		return arrow.PrimitiveTypes.Int64, ""
	case duckdb.TYPE_UBIGINT:
		return arrow.PrimitiveTypes.Uint64, ""
	case duckdb.TYPE_HUGEINT, duckdb.TYPE_UHUGEINT:
		return arrow.PrimitiveTypes.Float64, "DECIMAL(38,0)"
	case duckdb.TYPE_DECIMAL:
		return arrow.PrimitiveTypes.Float64, fmt.Sprintf("DECIMAL(%d,%d)", p.Width, p.Scale)
	case duckdb.TYPE_FLOAT:
		return arrow.PrimitiveTypes.Float32, ""
	case duckdb.TYPE_DOUBLE:
		return arrow.PrimitiveTypes.Float64, ""
	case duckdb.TYPE_DATE:
		return arrow.FixedWidthTypes.Date32, ""
	case duckdb.TYPE_TIME:
		return arrow.FixedWidthTypes.Time32ms, ""
	case duckdb.TYPE_TIMESTAMP, duckdb.TYPE_TIMESTAMP_S, duckdb.TYPE_TIMESTAMP_MS, duckdb.TYPE_TIMESTAMP_NS:
		return &arrow.TimestampType{Unit: arrow.Millisecond}, ""
	case duckdb.TYPE_BLOB:
		return arrow.BinaryTypes.Binary, ""
	default:
		// Unknown to DuckDB, or a type that the driver can't bind (INTERVAL,
		// nested types, …) or not without changing the value (TIMESTAMPTZ).
		// DuckDB reads all of these from text.
		return arrow.BinaryTypes.String, ""
	}
}

// restoreParam turns a value that came in the described Arrow type back into
// what typeName, the parameter's DuckDB type, calls for.
func restoreParam(v any, typeName string) (any, error) {
	switch v := v.(type) {
	case int64:
		return narrowInt(v, typeName), nil
	case float64:
		var width, scale int
		if _, err := fmt.Sscanf(typeName, "DECIMAL(%d,%d)", &width, &scale); err != nil {
			return v, nil
		}
		return decimalFromFloat(v, width, scale)
	}
	return v, nil
}

// narrowInt converts v to the parameter's own integer type, so that the
// statement has the result types it was described with. A value that does not
// fit stays as it is: comparing with it is legal, and storing it fails.
func narrowInt(v int64, typeName string) any {
	switch {
	case typeName == "TINYINT" && v >= math.MinInt8 && v <= math.MaxInt8:
		return int8(v)
	case typeName == "SMALLINT" && v >= math.MinInt16 && v <= math.MaxInt16:
		return int16(v)
	case typeName == "INTEGER" && v >= math.MinInt32 && v <= math.MaxInt32:
		return int32(v)
	case typeName == "UTINYINT" && v >= 0 && v <= math.MaxUint8:
		return uint8(v)
	case typeName == "USMALLINT" && v >= 0 && v <= math.MaxUint16:
		return uint16(v)
	case typeName == "UINTEGER" && v >= 0 && v <= math.MaxUint32:
		return uint32(v)
	}
	return v
}

// decimalFromFloat prepares a float64 for a DECIMAL(width,scale) parameter.
//
// A float64 keeps 15 digits. A number with more may have been changed on the
// client, where nobody noticed, so it is refused unless the changed digits are
// beyond the parameter's scale. What remains undetected is a long number that
// rounds to a short one, such as 100000000000.000001.
func decimalFromFloat(v float64, width, scale int) (any, error) {
	abs := math.Abs(v)
	// Below this many of the type's smallest units, rounding to the scale gives
	// the client's number: both conversions together are off by less than half
	// a unit.
	exactUnits := 1e15
	if scale == 0 {
		exactUnits = maxFloatInt
	}
	// Above this, the number is too large for the type: every value of the
	// type compares with it correctly, and storing it fails.
	limit := math.Pow10(width - scale)
	if math.IsNaN(v) || abs*math.Pow10(scale) < exactUnits || abs > limit {
		return v, nil
	}

	mantissa, _, _ := strings.Cut(strconv.FormatFloat(abs, 'e', -1, 64), "e")
	if digits := len(strings.Replace(mantissa, ".", "", 1)); digits > 15 || abs >= maxFloatInt {
		return nil, status.Errorf(codes.InvalidArgument,
			"a number for a DECIMAL(%d,%d) parameter has more than 15 digits, and the client sent it as a DOUBLE, which can't hold them; "+
				"write CAST(CAST(? AS VARCHAR) AS DECIMAL(%d,%d)) and bind it as a string", width, scale, width, scale)
	}
	if abs == limit {
		return v, nil // too large as well, and known to be exact
	}
	// As text, because DuckDB's cast from DOUBLE multiplies by the scale and is
	// off by a few units here.
	return strconv.FormatFloat(v, 'f', -1, 64), nil
}
