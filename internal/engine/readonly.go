//go:build duckdb_arrow

package engine

import (
	"fmt"
	"slices"
	"strings"

	"github.com/fairtier/duckflight/internal/config"
)

// readOnlyDSN is applied when the read-only instance is opened, before any
// boot SQL runs. Persistent secrets would be read from the server user's home
// directory; the read-only instance gets exactly the secrets boot SQL creates
// and nothing else. Community extensions are never needed there.
// ReadOnlyPoolLabel is the pool=… metric attribute of the read-only
// instance's pool and session manager.
const ReadOnlyPoolLabel = "read_only"

const readOnlyDSN = "?allow_persistent_secrets=false&allow_community_extensions=false"

// NewReadOnlyEngine creates the separate in-memory DuckDB instance that serves
// read-only sessions. cfg.ReadOnly must be non-nil.
//
// It is a second instance, not a second pool on the main one, because every
// setting that confines DuckDB is instance-wide (and one-way):
// enable_external_access, allowed_directories and lock_configuration cannot
// be applied per connection, and applying them to the main instance would
// break its writers. The instance boots like the main one — extensions,
// secrets, the Iceberg catalog (attached READ_ONLY) — and then, once, before
// the first connection is handed out:
//
//	SET allowed_directories = [...]     -- warehouse prefix(es) only
//	SET enable_external_access = false  -- no other file, URL or extension load
//	SET lock_configuration = true       -- no SET/RESET/PRAGMA can undo any of it
//
// Every later connection on the instance only runs USE lake."default": the
// settings above are global and locked, and re-running the boot SET
// statements would fail against the lock.
//
// What still works after that, verified against Lakekeeper + S3 in
// test/iceberg_integration_test.go: Iceberg reads of tables existing at boot
// and created afterwards (the REST catalog's HTTP traffic is not subject to
// the file-system allowlist), iceberg_snapshots(), and spilling to
// temp_directory (DuckDB allows its own temp directory implicitly).
func NewReadOnlyEngine(cfg *config.Config) (*Engine, error) {
	if cfg.ReadOnly == nil {
		return nil, fmt.Errorf("read-only engine requested without read-only config")
	}
	once, boot, bestEffort := bootPlan(cfg, modeReadOnly)
	harden := hardenSQL(readOnlyAllowedDirectories(cfg), readOnlyAllowedPaths(cfg))
	var perConn []bootStatement
	if cfg.IcebergEndpoint != "" {
		perConn = []bootStatement{useLakeDefault}
	}
	connector, err := newLockedConnector(readOnlyDSN, append(once, boot...), bestEffort, harden, nil, perConn)
	if err != nil {
		return nil, fmt.Errorf("failed to create read-only DuckDB connector: %w", err)
	}
	poolSize := cfg.ReadOnly.PoolSize
	if poolSize <= 0 {
		poolSize = cfg.PoolSize
	}
	return newEngine(connector, cfg, poolSize, ReadOnlyPoolLabel)
}

// readOnlyAllowedDirectories is [allowedDirectories] for the read-only
// instance.
func readOnlyAllowedDirectories(cfg *config.Config) []string {
	return allowedDirectories(cfg.ReadOnly.AllowedDirectories, cfg)
}

// readOnlyAllowedPaths is [tokenAllowedPaths] for the read-only instance; both
// instances fetch tokens from the same endpoint, each with its own client.
func readOnlyAllowedPaths(cfg *config.Config) []string { return tokenAllowedPaths(cfg, true) }

// allowedDirectories resolves an instance's configured allowlist. Unset (nil)
// and empty are the same: nothing but the catalog. Before 0.6.3 unset meant
// every S3 path when an Iceberg catalog was configured, i.e. every bucket the
// storage key reaches, which made forgetting the setting the open choice. The
// warehouse must be named (e.g. "s3://warehouse/"); without it the lake's
// data files are refused, and the server says so in a WARN at startup.
//
// The catalog itself is always added. Since DuckDB 2.0.1 (#28684) the REST
// catalog's HTTP requests are checked against the allowlist like any file, so
// without it the lockdown cut the instance off from the lake. It adds no reach
// the instance didn't have on 1.5, where that traffic was exempt. The catalog's
// default token endpoint (<endpoint>/v1/oauth/tokens) lies under it; an explicit
// one is in tokenAllowedPaths.
func allowedDirectories(dirs []string, cfg *config.Config) []string {
	if cfg.IcebergEndpoint == "" {
		return dirs
	}
	return append(slices.Clip(dirs), strings.TrimSuffix(cfg.IcebergEndpoint, "/")+"/")
}

// tokenAllowedPaths lists the single URLs a locked-down instance may reach:
// an explicit OAuth2 token endpoint, which the iceberg extension calls again
// whenever its token expires. It cannot go in allowed_directories, where DuckDB
// appends "/" to every entry, so "https://idp/token" would admit only paths
// below it and refuse the token URL itself. allowed_paths matches exactly.
func tokenAllowedPaths(cfg *config.Config, readOnly bool) []string {
	if id, _ := cfg.CatalogClient(readOnly); cfg.IcebergEndpoint == "" || id == "" || cfg.IcebergOAuth2URI == "" {
		return nil
	}
	return []string{cfg.IcebergOAuth2URI}
}

// hardenSQL is the one-way lockdown of a locked-down instance, main or
// read-only. Order matters:
// allowed_directories and allowed_paths can only be set while external access
// is still on, and lock_configuration must come last because it also locks
// itself.
func hardenSQL(dirs, paths []string) []bootStatement {
	var out []bootStatement
	if len(dirs) > 0 {
		out = append(out, bootStatement{
			"set allowed_directories", "SET allowed_directories = " + listLiteral(dirs),
		})
	}
	if len(paths) > 0 {
		out = append(out, bootStatement{
			"set allowed_paths", "SET allowed_paths = " + listLiteral(paths),
		})
	}
	return append(out,
		bootStatement{"disable external access", "SET enable_external_access = false"},
		bootStatement{"lock configuration", "SET lock_configuration = true"},
	)
}

// listLiteral renders a DuckDB list of string literals.
func listLiteral(items []string) string {
	quoted := make([]string, len(items))
	for i, it := range items {
		quoted[i] = quoteLiteral(it)
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}
