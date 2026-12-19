//go:build duckdb_arrow

package sqlguard

import (
	"context"
	"encoding/json"
	"fmt"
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
//     table whose name looks like a path or URL is refused.
//
// This is the parser half of the read-only boundary. The engine half — a
// separate DuckDB instance with external access off, the lake attached
// READ_ONLY and configuration locked — is what still holds if something here
// is missed; see the README's security section.
func (g *Guard) CheckReadOnly(ctx context.Context, query string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return errClosed
	}

	switch n, err := g.countStatements(query); {
	case err != nil:
		return err
	case n == 0:
		return &Violation{Reason: "empty query"}
	case n > 1:
		return &Violation{Reason: "only one statement at a time is allowed"}
	}
	body, explain, err := stripExplain(query)
	if err != nil {
		return err
	}
	res, err := g.serialize(ctx, body)
	if err != nil {
		return err
	}
	if res.Error {
		if res.ErrorType == "parser" {
			return &ParseError{Msg: res.ErrorMessage}
		}
		// json_serialize_sql's "Only SELECT statements can be serialized"
		// is the statement-type refusal. Other error types are refused too
		// (fail closed) but keep DuckDB's wording.
		if strings.Contains(res.ErrorMessage, "Only SELECT statements") {
			return &Violation{Reason: "only SELECT, EXPLAIN, DESCRIBE, SHOW and SUMMARIZE statements are allowed"}
		}
		return &Violation{Reason: res.ErrorMessage}
	}
	switch {
	case len(res.Statements) == 0 && explain:
		return &Violation{Reason: "EXPLAIN needs a statement to explain"}
	case len(res.Statements) == 0:
		return &Violation{Reason: "empty query"}
	case len(res.Statements) != 1:
		// Unreachable after countStatements; kept so this function never
		// passes a script even if that check changes.
		return &Violation{Reason: "only one statement at a time is allowed"}
	}
	for _, raw := range res.Statements {
		var node any
		if err := json.Unmarshal(raw, &node); err != nil {
			return fmt.Errorf("sqlguard: decode statement: %w", err)
		}
		if err := checkNode(node); err != nil {
			return err
		}
	}
	return nil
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
func checkNode(n any) error {
	switch v := n.(type) {
	case []any:
		for _, c := range v {
			if err := checkNode(c); err != nil {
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
				for _, k := range []string{"table_name", "schema_name", "catalog_name"} {
					if s, _ := v[k].(string); looksLikePath(s) {
						return &Violation{Reason: "reading files or URLs through a table reference is not allowed"}
					}
				}
			}
		}
		if name, ok := v["function_name"].(string); ok {
			if why, denied := deniedFunctions[strings.ToLower(name)]; denied {
				return &Violation{Reason: fmt.Sprintf("function %q is not allowed (%s)", name, why)}
			}
		}
		for _, c := range v {
			if err := checkNode(c); err != nil {
				return err
			}
		}
	}
	return nil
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
