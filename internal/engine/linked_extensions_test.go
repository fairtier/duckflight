//go:build duckdb_arrow && duckdb_use_static_lib

package engine

import (
	"slices"
	"strings"
	"testing"
)

// TestLinkedExtensions checks what the shipped link (internal/duckdblink)
// puts into the binary: DuckDB's own built-in extensions are registered and
// loaded, and the TPC-H and TPC-DS generators are not in it at all. It only
// builds with duckdb_use_static_lib, which is how CI and the image build.
func TestLinkedExtensions(t *testing.T) {
	eng := newTestEngine(t)
	ac := acquire(t, eng)

	rows := queryStrings(t, ac, `SELECT extension_name, install_mode, loaded FROM duckdb_extensions()
		WHERE install_mode = 'STATICALLY_LINKED' OR extension_name IN ('tpch', 'tpcds') ORDER BY extension_name`)
	var linked []string
	for _, row := range rows {
		name, rest, _ := strings.Cut(row, "|")
		if name != "tpch" && name != "tpcds" {
			linked = append(linked, row)
			continue
		}
		// Known to DuckDB's extension repository, so listed, but neither in
		// the binary nor loaded. (A developer may have installed one.)
		if rest != "NOT_INSTALLED|false" && rest != "REPOSITORY|false" {
			t.Errorf("%s is %s, want it neither linked nor loaded", name, rest)
		}
	}
	want := []string{
		"autocomplete|STATICALLY_LINKED|true",
		"core_functions|STATICALLY_LINKED|true",
		"icu|STATICALLY_LINKED|true",
		"json|STATICALLY_LINKED|true",
		"parquet|STATICALLY_LINKED|true",
	}
	if !slices.Equal(linked, want) {
		t.Errorf("statically linked extensions (and tpch, tpcds):\n got %q\nwant %q", linked, want)
	}
}
