// Package duckdblink keeps the TPC-H and TPC-DS data generators out of the
// server binary.
//
// By default duckdb-go-bindings links every extension in DuckDB's prebuilt
// static libraries, tpch and tpcds included. Their generators are licensed
// under the Transaction Processing Performance Council's EULA, not an open
// source license, and nothing in DuckFlight uses them. The released image is
// therefore built with the duckdb_use_static_lib tag and the flags link.sh
// prints: the same official archives the bindings would link (from the module
// go.sum pins, so this is not a custom DuckDB build and the official
// extensions keep loading), without libtpch_extension.a and
// libtpcds_extension.a, and with loader/static_extension_loader.c in place of
// upstream's loader. That file is upstream's minus its tpch and tpcds lines;
// the test in this package fails when upstream's changes, so a DuckDB bump
// that adds or renames an extension is looked at rather than dropped or linked
// unnoticed.
//
// A build without the tag still works and links DuckDB with tpch and tpcds,
// which is fine on a developer machine but is not what ships. CI builds and
// tests with the tag.
package duckdblink
