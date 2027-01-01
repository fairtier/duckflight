//go:build duckdb_arrow

package sqlguard

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// CheckReadOnly decides whether query may run in a read-only session. It
// returns nil when it may, a [*Violation] when the policy refuses it, and a
// [*ParseError] when DuckDB cannot parse it at all.
//
// The policy, in the order it is applied:
//
//  0. One statement. The text must be exactly one
//     statement as DuckDB's own parser splits it (duckdb_extract_statements,
//     on the text exactly as the client sent it, which is the text the
//     engine runs). A script is refused whole, whatever it contains, so a
//     difference between what is checked and what runs can never smuggle in
//     a second statement.
//
//  1. Statement type. Only what DuckDB parses as a SELECT node is allowed:
//     SELECT, WITH … SELECT, VALUES, FROM-first `FROM tbl`, set operations,
//     DESCRIBE, SHOW, SUMMARIZE (DuckDB rewrites all three to a SELECT over a
//     SHOW_REF). json_serialize_sql refuses every other statement type, which
//     is what makes this an allowlist decided by the parser rather than by
//     keyword matching: `WITH x AS (…) INSERT …` is an INSERT to DuckDB and is
//     refused. A plain `EXPLAIN <select>` is allowed; EXPLAIN ANALYZE is not,
//     because it executes the statement it explains.
//
//  2. Table functions, by allowlist ([allowedTableFunctions]). A SELECT can
//     read files or URLs through read_csv/read_text/read_parquet/glob/…, and
//     run SQL hidden in a string literal through query()/query_table() — a
//     string this check cannot see into. The allowlist keeps the generators
//     and catalog introspection an analyst needs and refuses the rest.
//
//  3. Scalar functions, by denylist ([deniedFunctions]): the few that read
//     the process environment or mutate state from inside a SELECT.
//
//  4. Replacement scans. `FROM 's3://bucket/x.parquet'` or `FROM 'x.csv'` is a
//     table reference DuckDB turns into a file read at bind time, so a base
//     table whose name looks like a path or URL is refused, and so is a
//     qualified name that DuckDB joins into a file name, `FROM data.csv`
//     ([namesFile]), unless it names a table or view in the catalog
//     ([Guard.CheckReadOnlyResolving]).
//
// This is the parser half of the read-only boundary. The engine half — a
// separate DuckDB instance with external access off, the lake attached
// READ_ONLY and configuration locked — is what still holds if something here
// is missed; see the README's security section.
func (g *Guard) CheckReadOnly(ctx context.Context, query string) error {
	return g.CheckReadOnlyResolving(ctx, query, nil)
}

// TableResolver reports whether a qualified name (its parts as the parser
// split them) binds to a table or view in the catalog the statement will run
// in. An error means it could not tell, and the name is refused.
type TableResolver func(ctx context.Context, parts []string) (bool, error)

// CheckReadOnlyResolving is [Guard.CheckReadOnly] that asks resolve about
// every qualified name that ends in a file type ([namesFile]): DuckDB reads
// such a name as a file only when no table of that name binds, so a real
// table `raw.json` is allowed and `data.csv`, naming nothing, is refused. A
// nil resolve refuses every such name. resolve runs after the guard's own
// lock is released, so a slow catalog does not hold up other checks.
func (g *Guard) CheckReadOnlyResolving(ctx context.Context, query string, resolve TableResolver) error {
	fileNames, err := g.checkReadOnly(ctx, query)
	if err != nil {
		return err
	}
	seen := make(map[string]bool, len(fileNames))
	for _, parts := range fileNames {
		key := strings.ToLower(quoteParts(parts)) // DuckDB binds names case-insensitively
		if seen[key] {
			continue
		}
		seen[key] = true
		// No table has more than catalog, schema and name.
		if resolve == nil || len(parts) > 3 {
			return fileNameViolation(parts)
		}
		ok, err := resolve(ctx, parts)
		if err != nil {
			return &ResolveError{Name: quoteParts(parts), Err: err}
		}
		if !ok {
			return fileNameViolation(parts)
		}
	}
	return nil
}

// ResolveError is a name the resolver could not look up: the statement is
// not run, but it is not a policy refusal either (the catalog was slow or
// down, the caller's deadline passed). Err is the resolver's error, so a
// context error or a gRPC status survives for the caller to map.
type ResolveError struct {
	Name string
	Err  error
}

func (e *ResolveError) Error() string {
	return fmt.Sprintf("could not check %s against the catalog: %v", e.Name, e.Err)
}

func (e *ResolveError) Unwrap() error { return e.Err }

func fileNameViolation(parts []string) *Violation {
	return &Violation{Reason: fmt.Sprintf(
		"reading files through a table reference is not allowed: %s names no table or view in the catalog, and a qualified name ending in a file type (csv, parquet, json, ...) that names none is read as a file",
		quoteParts(parts))}
}

// quoteParts renders a qualified name for a message, each part quoted.
func quoteParts(parts []string) string {
	q := make([]string, len(parts))
	for i, p := range parts {
		q[i] = `"` + strings.ReplaceAll(p, `"`, `""`) + `"`
	}
	return strings.Join(q, ".")
}

// checkReadOnly is the policy under the guard's lock. It returns the
// qualified names that end in a file type, for the caller to resolve.
func (g *Guard) checkReadOnly(ctx context.Context, query string) ([][]string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil, errClosed
	}

	switch n, err := g.countStatements(query); {
	case err != nil:
		return nil, err
	case n == 0:
		return nil, &Violation{Reason: "empty query"}
	case n > 1:
		return nil, &Violation{Reason: "only one statement at a time is allowed"}
	}
	body, explain, err := stripExplain(query)
	if err != nil {
		return nil, err
	}
	res, err := g.serialize(ctx, body)
	if err != nil {
		return nil, err
	}
	if res.Error {
		if res.ErrorType == "parser" {
			return nil, &ParseError{Msg: res.ErrorMessage}
		}
		// json_serialize_sql's "Only SELECT statements can be serialized"
		// is the statement-type refusal. Other error types are refused too
		// (fail closed) but keep DuckDB's wording.
		if strings.Contains(res.ErrorMessage, "Only SELECT statements") {
			return nil, &Violation{Reason: "only SELECT, EXPLAIN, DESCRIBE, SHOW and SUMMARIZE statements are allowed"}
		}
		return nil, &Violation{Reason: res.ErrorMessage}
	}
	switch {
	case len(res.Statements) == 0 && explain:
		return nil, &Violation{Reason: "EXPLAIN needs a statement to explain"}
	case len(res.Statements) == 0:
		return nil, &Violation{Reason: "empty query"}
	case len(res.Statements) != 1:
		// Unreachable after countStatements; kept so this function never
		// passes a script even if that check changes.
		return nil, &Violation{Reason: "only one statement at a time is allowed"}
	}
	var fileNames [][]string
	for _, raw := range res.Statements {
		var node any
		if err := json.Unmarshal(raw, &node); err != nil {
			return nil, fmt.Errorf("sqlguard: decode statement: %w", err)
		}
		if err := checkNode(node, &fileNames); err != nil {
			return nil, err
		}
	}
	return fileNames, nil
}

// allowedTableFunctions are the table functions a read-only session may call
// in a FROM clause. Everything else is refused, including every function that
// reads a path or URL (read_*, glob, parquet_*, sniff_csv, iceberg_scan, …)
// and the two that execute SQL from a string (query, query_table).
//
// iceberg_snapshots/iceberg_metadata take a table *or* a path; a path is
// still confined by the engine's allowed_directories.
var allowedTableFunctions = map[string]bool{
	"range":               true,
	"generate_series":     true,
	"unnest":              true,
	"repeat":              true,
	"json_each":           true,
	"json_tree":           true,
	"duckdb_columns":      true,
	"duckdb_constraints":  true,
	"duckdb_databases":    true,
	"duckdb_dependencies": true,
	"duckdb_functions":    true,
	"duckdb_indexes":      true,
	"duckdb_keywords":     true,
	"duckdb_schemas":      true,
	"duckdb_sequences":    true,
	"duckdb_tables":       true,
	"duckdb_types":        true,
	"duckdb_views":        true,
	"pragma_table_info":   true,
	"pragma_show":         true,
	"pragma_version":      true,
	"iceberg_snapshots":   true,
	"iceberg_metadata":    true,
}

// deniedFunctions are scalar functions refused anywhere in a read-only
// statement. getenv exists only in the DuckDB CLI today, but it is the
// canonical credential leak, so it is named here regardless of build.
var deniedFunctions = map[string]string{
	"getenv":       "reads the server's environment",
	"which_secret": "reveals secret configuration",
	"nextval":      "mutates a sequence",
	"currval":      "reads sequence state",
	"setseed":      "mutates connection state",
}

// checkNode walks one serialized statement. The AST is walked generically
// rather than through typed structs: an unfamiliar node shape is still
// descended into, so a table function nested somewhere this code did not
// anticipate (a CTE, a lateral join, a subquery in a projection) is still
// found.
func checkNode(n any, fileNames *[][]string) error {
	switch v := n.(type) {
	case []any:
		for _, c := range v {
			if err := checkNode(c, fileNames); err != nil {
				return err
			}
		}
	case map[string]any:
		if typ, _ := v["type"].(string); typ != "" {
			switch typ {
			case "TABLE_FUNCTION":
				fn, _ := v["function"].(map[string]any)
				name, _ := fn["function_name"].(string)
				if !allowedTableFunctions[strings.ToLower(name)] {
					return &Violation{Reason: fmt.Sprintf("table function %q is not allowed", name)}
				}
			case "BASE_TABLE":
				parts, all := tableNameParts(v)
				for _, s := range all {
					if looksLikePath(s) {
						return &Violation{Reason: "reading files or URLs through a table reference is not allowed"}
					}
				}
				if namesFile(parts) {
					// Allowed only if it names a table: the caller resolves it.
					*fileNames = append(*fileNames, parts)
				}
			}
		}
		if name, ok := v["function_name"].(string); ok {
			if why, denied := deniedFunctions[strings.ToLower(name)]; denied {
				return &Violation{Reason: fmt.Sprintf("function %q is not allowed (%s)", name, why)}
			}
		}
		for _, c := range v {
			if err := checkNode(c, fileNames); err != nil {
				return err
			}
		}
	}
	return nil
}

// tableNameParts returns the parts of a BASE_TABLE's name, and every part
// to check for a path. A name of more than three parts keeps its middle ones
// only in qualified_name.path (`FROM a.b.c.d.csv` serializes catalog "a",
// schema "d", table "csv"), and DuckDB joins the whole path into the file
// name, so the path is the name when it is there; catalog, schema and table
// are the fallback, and are checked for a path too.
func tableNameParts(v map[string]any) (name, all []string) {
	var path []string
	if qn, ok := v["qualified_name"].(map[string]any); ok {
		ps, _ := qn["path"].([]any)
		for _, p := range ps {
			if s, ok := p.(string); ok && s != "" {
				path = append(path, s)
			}
		}
	}
	var fields []string
	for _, k := range []string{"catalog_name", "schema_name", "table_name"} {
		if s, _ := v[k].(string); s != "" {
			fields = append(fields, s)
		}
	}
	name = fields
	if len(path) >= len(fields) {
		name = path
	}
	return name, append(slices.Clip(path), fields...)
}

// namesFile reports whether a qualified table name (catalog, schema, table,
// each part present) is one DuckDB's replacement scans would read as a file
// when no table of that name binds. DuckDB joins the parts with "." into a
// path, so `FROM data.csv` (schema "data", table "csv") reads the file
// data.csv, `FROM f.csv.gz` a compressed one, and `FROM x.duckdb` opens a
// database file: none of the parts looks like a path on its own. A single
// part needs a "." to be a file name, which [looksLikePath] already refuses.
//
// What counts is the file type at the end: the last part, or the one before
// a compression suffix. The lists are a superset of what DuckDB 2.0.1 matches
// (it strips only .gz and .zst, and reads no bare "ns.gz"); extra refusals
// cost nothing real. They hold DuckDB 2.0.1's readers (built in and by
// extension, loaded or not: an extension loaded later adds its types) and
// belong on the same review on every DuckDB upgrade as
// [allowedTableFunctions]. A name it matches is not refused here but handed
// to the caller's resolver, since a real table may be called like one (dlt
// names tables after resources: "raw.json"); only one that names no table is
// refused. The engine's confinement holds below this check either way: it
// refuses local files and every URL outside the allowlist.
func namesFile(parts []string) bool {
	if len(parts) < 2 {
		return false
	}
	last := strings.ToLower(parts[len(parts)-1])
	if compressionSuffixes[last] && len(parts) > 2 {
		last = strings.ToLower(parts[len(parts)-2])
	}
	return fileSuffixes[last] || compressionSuffixes[last]
}

// fileSuffixes are the file types a DuckDB replacement scan reads. See
// [namesFile].
var fileSuffixes = map[string]bool{
	"csv": true, "tsv": true, "parquet": true,
	"json": true, "jsonl": true, "ndjson": true, "geojson": true,
	"avro": true, "arrow": true, "ipc": true, "feather": true,
	"xlsx": true, "xls": true,
	"duckdb": true, "ddb": true, "db": true, "sqlite": true, "sqlite3": true,
	"shp": true, "gpkg": true, "fgb": true, "kml": true, "gml": true,
	"orc": true, "vortex": true, "lance": true, "txt": true,
}

// compressionSuffixes wrap a file type ("f.csv.gz").
var compressionSuffixes = map[string]bool{
	"gz": true, "gzip": true, "zst": true, "zstd": true,
	"bz2": true, "xz": true, "lz4": true, "snappy": true,
}

// looksLikePath reports whether a table name would be taken by DuckDB as a
// file or URL for a replacement scan. Quoted identifiers containing these
// characters are refused too; that costs nothing real.
func looksLikePath(s string) bool {
	return strings.ContainsAny(s, `/\:.*?`)
}

// stripExplain recognizes a leading EXPLAIN and returns the statement it
// explains, which the caller then checks as a statement of its own.
//
// The engine runs the original text, so the returned body must be exactly the
// tokens DuckDB reads after EXPLAIN. That holds only because this function
// lexes nothing but ASCII whitespace and the keyword itself: comments, quotes
// and Unicode spaces are all inside the body, where DuckDB's parser reads them
// the same way whether or not EXPLAIN precedes them. A hand-written comment
// lexer here once ended `--` comments at '\n' only, while DuckDB also ends
// them at '\r', which let `EXPLAIN --x\rANALYZE INSERT …\nSELECT 1` pass as
// `SELECT 1` and run an INSERT. So:
//
//   - a comment or anything but ASCII whitespace before EXPLAIN means the text
//     is not taken as an EXPLAIN at all; DuckDB then judges the whole text,
//     and refuses it as not a SELECT;
//   - EXPLAIN must be followed by ASCII whitespace, and the body must not
//     start with what would make DuckDB read options or ANALYZE.
func stripExplain(query string) (body string, explain bool, err error) {
	rest := strings.TrimLeft(query, asciiSpace)
	kw, after := leadingWord(rest)
	if !strings.EqualFold(kw, "EXPLAIN") {
		return query, false, nil
	}
	if after == "" || !strings.ContainsRune(asciiSpace, rune(after[0])) {
		if after != "" && isIdentByte(after[0]) {
			// EXPLAIN1, EXPLAIN_x, EXPLAINé: a longer identifier, not the
			// keyword. DuckDB judges the whole text.
			return query, false, nil
		}
		return "", true, &Violation{Reason: "EXPLAIN must be followed by a space and the statement it explains"}
	}
	after = strings.TrimLeft(after, asciiSpace)
	next, _ := leadingWord(after)
	switch {
	case strings.EqualFold(next, "ANALYZE"), strings.EqualFold(next, "ANALYSE"): //nolint:misspell // DuckDB accepts the British spelling
		return "", true, &Violation{Reason: "EXPLAIN ANALYZE executes the statement and is not allowed"}
	case strings.HasPrefix(after, "("):
		return "", true, &Violation{Reason: "EXPLAIN options are not allowed"}
	}
	return after, true, nil
}

// asciiSpace is the whitespace stripExplain skips. DuckDB treats all of it as
// whitespace (and more: some Unicode spaces), so skipping it never hides a
// token from the check.
const asciiSpace = " \t\r\n\f\v"

// isIdentByte reports whether b continues an identifier in DuckDB's scanner:
// a letter, digit, underscore, dollar sign, or any byte of a multi-byte UTF-8
// character.
func isIdentByte(b byte) bool {
	return b == '_' || b == '$' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= 0x80
}

func leadingWord(s string) (word, rest string) {
	i := 0
	for i < len(s) && (s[i] == '_' || s[i] >= 'a' && s[i] <= 'z' || s[i] >= 'A' && s[i] <= 'Z') {
		i++
	}
	return s[:i], s[i:]
}
