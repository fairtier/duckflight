//go:build duckdb_arrow && sqlalchemy_integration

package duckflight_test

// The Arrow Flight SQL JDBC driver that the test runs, from Maven Central.
// CI caches the downloaded jar keyed on this file, so a run reaches Maven
// only when the pin changes. Keep anything else out of this file.
const (
	jdbcDriverVersion = "20.0.0"
	jdbcDriverSHA256  = "dcab7a551324d02bda3ebf2e4e5e29ec62f40d12eb561b8991e144a6bcc7a2a9"
)
