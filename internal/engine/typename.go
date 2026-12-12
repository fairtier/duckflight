//go:build duckdb_arrow

package engine

import (
	"fmt"
	"regexp"
	"strings"

	bindings "github.com/duckdb/duckdb-go-bindings"
)

// typeNames are the SQL names of DuckDB's types that need no parameters,
// spelled the way CREATE TABLE accepts them.
var typeNames = map[bindings.Type]string{
	bindings.TypeBoolean:       "BOOLEAN",
	bindings.TypeTinyInt:       "TINYINT",
	bindings.TypeSmallInt:      "SMALLINT",
	bindings.TypeInteger:       "INTEGER",
	bindings.TypeBigInt:        "BIGINT",
	bindings.TypeUTinyInt:      "UTINYINT",
	bindings.TypeUSmallInt:     "USMALLINT",
	bindings.TypeUInteger:      "UINTEGER",
	bindings.TypeUBigInt:       "UBIGINT",
	bindings.TypeHugeInt:       "HUGEINT",
	bindings.TypeUHugeInt:      "UHUGEINT",
	bindings.TypeFloat:         "FLOAT",
	bindings.TypeDouble:        "DOUBLE",
	bindings.TypeDate:          "DATE",
	bindings.TypeTime:          "TIME",
	bindings.TypeTimeNS:        "TIME_NS",
	bindings.TypeTimeTZ:        "TIME WITH TIME ZONE",
	bindings.TypeTimestamp:     "TIMESTAMP",
	bindings.TypeTimestampS:    "TIMESTAMP_S",
	bindings.TypeTimestampMS:   "TIMESTAMP_MS",
	bindings.TypeTimestampNS:   "TIMESTAMP_NS",
	bindings.TypeTimestampTZ:   "TIMESTAMP WITH TIME ZONE",
	bindings.TypeTimestampTZNS: "TIMESTAMPTZ_NS",
	bindings.TypeInterval:      "INTERVAL",
	bindings.TypeVarchar:       "VARCHAR",
	bindings.TypeBlob:          "BLOB",
	bindings.TypeBit:           "BIT",
	bindings.TypeUUID:          "UUID",
	bindings.TypeBigNum:        "BIGNUM",
	bindings.TypeVariant:       "VARIANT",
	// An Arrow column of type null: DuckDB's CREATE TABLE … AS gives it
	// DuckDB's NULL type too, which only a quoted name reaches.
	bindings.TypeSQLNull: `"NULL"`,
}

// typeName returns the SQL for a DuckDB type, for a CREATE TABLE column. A
// type with an alias (JSON is a VARCHAR named JSON) goes by the alias, as
// DuckDB itself prints it. ENUM is missing on purpose: DuckDB reads an Arrow
// dictionary as its value type, so no Arrow column becomes one.
func typeName(lt bindings.LogicalType) (string, error) {
	if alias := bindings.LogicalTypeGetAlias(lt); alias != "" {
		if plainIdent.MatchString(alias) {
			return alias, nil
		}
		return quoteIdent(alias), nil
	}
	id := bindings.GetTypeId(lt)
	if name, ok := typeNames[id]; ok {
		return name, nil
	}
	switch id {
	case bindings.TypeDecimal:
		return fmt.Sprintf("DECIMAL(%d,%d)", bindings.DecimalWidth(lt), bindings.DecimalScale(lt)), nil
	case bindings.TypeList:
		child := bindings.ListTypeChildType(lt)
		defer bindings.DestroyLogicalType(&child)
		name, err := typeName(child)
		return name + "[]", err
	case bindings.TypeArray:
		child := bindings.ArrayTypeChildType(lt)
		defer bindings.DestroyLogicalType(&child)
		name, err := typeName(child)
		return fmt.Sprintf("%s[%d]", name, bindings.ArrayTypeArraySize(lt)), err
	case bindings.TypeMap:
		key := bindings.MapTypeKeyType(lt)
		defer bindings.DestroyLogicalType(&key)
		value := bindings.MapTypeValueType(lt)
		defer bindings.DestroyLogicalType(&value)
		k, err := typeName(key)
		if err != nil {
			return "", err
		}
		v, err := typeName(value)
		return "MAP(" + k + ", " + v + ")", err
	case bindings.TypeStruct:
		return membersName("STRUCT", lt, bindings.StructTypeChildCount(lt),
			bindings.StructTypeChildName, bindings.StructTypeChildType)
	case bindings.TypeUnion:
		return membersName("UNION", lt, bindings.UnionTypeMemberCount(lt),
			bindings.UnionTypeMemberName, bindings.UnionTypeMemberType)
	case bindings.TypeGeometry:
		if crs := bindings.GeometryTypeGetCRS(lt); crs != "" {
			return "GEOMETRY(" + quoteLiteral(crs) + ")", nil
		}
		return "GEOMETRY", nil
	}
	return "", fmt.Errorf("DuckDB type %d has no SQL name to create a column with", id)
}

// membersName renders a STRUCT or UNION: KIND("name" TYPE, …).
func membersName(kind string, lt bindings.LogicalType, n bindings.IdxT,
	name func(bindings.LogicalType, bindings.IdxT) string,
	typ func(bindings.LogicalType, bindings.IdxT) bindings.LogicalType,
) (string, error) {
	members := make([]string, n)
	for i := range n {
		child := typ(lt, i)
		t, err := typeName(child)
		bindings.DestroyLogicalType(&child)
		if err != nil {
			return "", err
		}
		members[i] = quoteIdent(name(lt, i)) + " " + t
	}
	return kind + "(" + strings.Join(members, ", ") + ")", nil
}

var plainIdent = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

func quoteIdent(s string) string {
	return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
}
