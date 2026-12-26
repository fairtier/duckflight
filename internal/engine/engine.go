//go:build duckdb_arrow

package engine

import (
	"context"
	"database/sql/driver"
	"fmt"
	"log/slog"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/fairtier/duckflight/internal/config"
)

// Engine owns the DuckDB connector, runs boot SQL, and provides
// an Arrow connection pool for query execution.
type Engine struct {
	connector *duckdb.Connector
	Pool      *ArrowPool
	WriteMu   sync.Mutex
	cfg       *config.Config
}

// quoteLiteral renders s as a single-quoted SQL string literal, doubling any
// embedded quote. DuckDB's standard single-quoted literals have no backslash
// escapes, so doubling is sufficient. Without it a config value containing a
// quote would terminate the literal and inject SQL that runs on every new
// connection.
func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// bootStatement is one boot SQL statement plus a log-safe label. The label is
// used in error messages instead of the statement text, because the CREATE
// SECRET statements embed live Iceberg/S3 credentials and boot errors are
// logged to stderr and shipped to the OTLP collector.
type bootStatement struct {
	label string
	sql   string
}

// bootMode says which of DuckFlight's DuckDB instances a boot plan is for.
type bootMode int

const (
	// modeUnrestricted is the main instance with Config.Unrestricted: no
	// lockdown, extensions autoload, every connection re-runs the boot SQL.
	modeUnrestricted bootMode = iota
	// modeLocked is the main, read-write instance, locked down once booted.
	modeLocked
	// modeReadOnly is the read-only instance: locked down, lake READ_ONLY.
	modeReadOnly
)

// lockedDown reports whether the instance is cut off from the outside after
// boot, so that everything it needs must be loaded before.
func (m bootMode) lockedDown() bool { return m != modeUnrestricted }

// mainDSN is applied when the main instance is opened, locked down or
// unrestricted. Persistent secrets would be read from (and written to) the
// server user's home directory: a secret planted there would be loaded at the
// next start, and on the unrestricted instance a client's CREATE PERSISTENT
// SECRET would land there. The instance gets exactly the secrets boot SQL
// creates; bootPlan starts the secret manager so that a client cannot turn
// persistence back on (TestNoPersistentSecrets). Community
// extensions stay allowed: an extras image may carry one for LoadExtensions,
// and once external access is off nothing more can be loaded anyway.
const mainDSN = "?allow_persistent_secrets=false"

// NewEngine creates the main, read-write in-memory DuckDB engine.
//
// Unless cfg.Unrestricted, the instance is locked down exactly like the
// read-only one once it has booted: allowed_directories (the warehouse and the
// catalog), enable_external_access=false and lock_configuration=true. What a
// client can then reach is the lake, through the catalog, and nothing else of
// the machine: no local file (not /proc/self/environ, not a mounted Secret), no
// other bucket or URL, no extension load, no SET. Writes to the lake keep
// working because allowed_directories admits writes as well as reads.
func NewEngine(cfg *config.Config) (*Engine, error) {
	if cfg.Unrestricted {
		return newUnrestrictedEngine(cfg)
	}
	once, boot, bestEffort := bootPlan(cfg, modeLocked)
	// Every connection after the first re-attaches the lake if it is gone (a
	// no-op otherwise: clients may not DETACH, so only something else could
	// have detached it), then makes sure of the default
	// namespace and USEs it. Nothing else can run again after the lockdown:
	// SETs are locked and INSTALL/LOAD need external access.
	var perConn []bootStatement
	for _, b := range boot {
		if b.label == labelAttach {
			perConn = append(perConn, b)
		}
	}
	var perConnBestEffort []bootStatement
	for _, b := range bestEffort {
		if !strings.HasPrefix(b.sql, "SET ") {
			perConnBestEffort = append(perConnBestEffort, b)
		}
	}
	harden := hardenSQL(allowedDirectories(cfg.AllowedDirectories, cfg), tokenAllowedPaths(cfg, false))
	connector, err := newLockedConnector(mainDSN, append(once, boot...), bestEffort, harden, perConn, perConnBestEffort)
	if err != nil {
		return nil, fmt.Errorf("failed to create DuckDB connector: %w", err)
	}
	return newEngine(connector, cfg, cfg.PoolSize, "")
}

// newLockedConnector opens an instance that boots once, on its first
// connection, and then hardens itself. Every later connection runs perConn
// (fatal) and perConnBestEffort, which must be statements the locked instance
// still accepts.
func newLockedConnector(dsn string, boot, bestEffort, harden, perConn, perConnBestEffort []bootStatement) (*duckdb.Connector, error) {
	var (
		mu       sync.Mutex
		hardened bool
	)
	return duckdb.NewConnector(dsn, func(execer driver.ExecerContext) error {
		mu.Lock()
		defer mu.Unlock()
		if hardened {
			if err := runBoot(execer, perConn); err != nil {
				return err
			}
			runBestEffort(execer, perConnBestEffort)
			return nil
		}
		if err := runBoot(execer, boot); err != nil {
			return err
		}
		runBestEffort(execer, bestEffort)
		if err := runBoot(execer, harden); err != nil {
			return err
		}
		hardened = true
		return nil
	})
}

// newUnrestrictedEngine is the main instance without a lockdown.
func newUnrestrictedEngine(cfg *config.Config) (*Engine, error) {
	once, boot, bestEffort := bootPlan(cfg, modeUnrestricted)
	var (
		mu     sync.Mutex
		booted bool
	)
	runOnce := func(execer driver.ExecerContext) error {
		mu.Lock()
		defer mu.Unlock()
		if booted {
			return nil
		}
		if err := runBoot(execer, once); err != nil {
			return err
		}
		booted = true
		return nil
	}
	connector, err := duckdb.NewConnector(mainDSN, func(execer driver.ExecerContext) error {
		// This runs for every connection ever opened, not only at startup. A
		// fatal statement that starts failing later does not crash the server;
		// it stops ended sessions' connections from being replaced. So what
		// DuckDB may refuse later belongs in once or bestEffort.
		if err := runOnce(execer); err != nil {
			return err
		}
		if err := runBoot(execer, boot); err != nil {
			return err
		}
		runBestEffort(execer, bestEffort)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create DuckDB connector: %w", err)
	}
	return newEngine(connector, cfg, cfg.PoolSize, "")
}

func newEngine(connector *duckdb.Connector, cfg *config.Config, poolSize int, label string) (*Engine, error) {
	pool, err := NewLabeledArrowPool(connector, poolSize, label)
	if err != nil {
		_ = connector.Close()
		return nil, fmt.Errorf("failed to create arrow pool: %w", err)
	}
	return &Engine{connector: connector, Pool: pool, cfg: cfg}, nil
}

// bootPlan builds the boot SQL for an engine. once holds the instance-wide
// settings DuckDB refuses to set again after they have been used, even to the
// same value: they run before boot, for the first connection only. bestEffort
// statements run after boot and log a failure instead of failing it.
//
// The other SETs are instance-wide too, but stay in boot: DuckDB accepts them
// at any time, and repeating them undoes a client's SET memory_limit.
//
// A locked-down instance (mode.lockedDown) differs in what it must have in
// place *before* [hardenSQL] cuts it off from the outside: every extension
// Iceberg needs is loaded explicitly, because nothing can be autoloaded
// afterwards. The read-only instance also attaches the catalog READ_ONLY and
// never tries to create the default namespace.
func bootPlan(cfg *config.Config, mode bootMode) (once, boot, bestEffort []bootStatement) {
	readOnly := mode == modeReadOnly
	memoryLimit, tempDir := cfg.MemoryLimit, cfg.TempDirectory
	tempMax, readOnlyTempMax := cfg.SpillLimits()
	if readOnly {
		if cfg.ReadOnly.MemoryLimit != "" {
			memoryLimit = cfg.ReadOnly.MemoryLimit
		}
		tempMax = readOnlyTempMax
		if tempDir != "" {
			// Two DuckDB instances must not share a spill directory: each
			// owns and cleans up the files it creates there.
			tempDir = filepath.Join(tempDir, "read-only")
		}
	}

	boot = []bootStatement{
		{"set autoinstall_known_extensions", "SET autoinstall_known_extensions = true"},
		{"set autoload_known_extensions", "SET autoload_known_extensions = true"},
		{"set memory_limit", "SET memory_limit = " + quoteLiteral(memoryLimit)},
		{"set threads", fmt.Sprintf("SET threads = %d", cfg.MaxThreads)},
		// memory_limit counts what DuckDB has in use, not what its allocator
		// keeps after a free. Without these threads that only goes back to the
		// system when a later allocation happens to trigger it, so the process
		// grows with every large query, hundreds of MiB past memory_limit,
		// until the container is killed.
		{"set allocator_background_threads", "SET allocator_background_threads = true"},
		// DuckDB 2.0 trusts a Parquet file's min/max to bound every FLOAT and
		// DOUBLE value unless the file says otherwise with a nan_count, which
		// the writers our tables come from (pyarrow under dlt and pyiceberg,
		// DuckDB 1.5) don't write. Their min/max leave NaN out, so `x > 100`,
		// `x = 'NaN'` and even `isnan(x)` skipped the row groups holding one.
		{"set parquet_can_have_nan", "SET GLOBAL parquet_can_have_nan = true"},
	}

	if cfg.ExtensionDir != "" {
		boot = append(boot, bootStatement{
			"set extension_directory", "SET extension_directory = " + quoteLiteral(cfg.ExtensionDir),
		})
	}

	// Persistent secrets are off on every instance (the DSN), but a setting
	// is only a default until the secret manager starts: before then a
	// client's own `SET allow_persistent_secrets = true` (or
	// `secret_directory`) is accepted, after it DuckDB refuses any change
	// ("Changing Secret Manager settings after the secret manager is used").
	// The unrestricted instance has no lock_configuration to refuse it, so
	// the manager is started here, before any client statement.
	once = []bootStatement{{"start secret manager", "SELECT count(*) FROM duckdb_secrets()"}}

	if tempDir != "" {
		// "Cannot switch temporary directory after the current one has been
		// used", i.e. once any query has spilled.
		once = append(once, bootStatement{"set temp_directory", "SET temp_directory = " + quoteLiteral(tempDir)})
		if tempMax > 0 {
			// Repeated to undo a client's own. Not in boot, because DuckDB
			// refuses it while more than that is in use.
			setMax := bootStatement{"set max_temp_directory_size", fmt.Sprintf("SET max_temp_directory_size = '%dMiB'", tempMax)}
			once = append(once, setMax)
			bestEffort = append(bestEffort, setMax)
		}
	}

	var extensions []string
	if cfg.IcebergEndpoint != "" {
		extensions = append(extensions, "iceberg")
		if mode.lockedDown() {
			// An unrestricted instance autoloads these on first use. A
			// locked-down one cannot: once external access is off, loading an
			// extension file is refused, and the first Iceberg scan would fail
			// on the missing S3 filesystem or Avro manifest reader.
			extensions = append(extensions, "httpfs", "avro")
		}
	}
	if !readOnly {
		for _, ext := range cfg.LoadExtensions {
			if !slices.Contains(extensions, ext) {
				extensions = append(extensions, ext)
			}
		}
	}
	for _, ext := range extensions {
		// Names are spliced as identifiers: quote them, so a configured name
		// cannot carry a second statement.
		boot = append(boot, bootStatement{"install " + ext, "INSTALL " + quoteIdent(ext)})
		boot = append(boot, bootStatement{"load " + ext, "LOAD " + quoteIdent(ext)})
	}

	if cfg.IcebergEndpoint == "" {
		return once, boot, bestEffort
	}

	// Catalog auth (OAuth2) — optional. The read-only instance may have a
	// client of its own (ReadOnlyConfig.IcebergClientID).
	clientID, clientSecret := cfg.CatalogClient(readOnly)
	if clientID != "" {
		boot = append(boot, bootStatement{"create iceberg secret", fmt.Sprintf(
			`CREATE SECRET IF NOT EXISTS iceberg_secret (
				TYPE iceberg,
				CLIENT_ID %s,
				CLIENT_SECRET %s,
				OAUTH2_SERVER_URI %s
			)`, quoteLiteral(clientID), quoteLiteral(clientSecret), quoteLiteral(cfg.IcebergOAuth2URI))})
	}

	// S3 data layer credentials — optional
	if cfg.S3Endpoint != "" {
		urlStyle := cfg.S3URLStyle
		if urlStyle == "" {
			urlStyle = "path"
		}
		boot = append(boot, bootStatement{"create s3 secret", fmt.Sprintf(
			`CREATE OR REPLACE SECRET s3_secret (
				TYPE s3,
				KEY_ID %s,
				SECRET %s,
				ENDPOINT %s,
				REGION %s,
				URL_STYLE %s,
				USE_SSL %t
			)`, quoteLiteral(cfg.S3AccessKey), quoteLiteral(cfg.S3SecretKey), quoteLiteral(cfg.S3Endpoint),
			quoteLiteral(cfg.S3Region), quoteLiteral(urlStyle), !cfg.S3DisableSSL)})
	}

	// ATTACH iceberg catalog
	attachSQL := fmt.Sprintf("ATTACH IF NOT EXISTS %s AS lake (TYPE iceberg, ENDPOINT %s",
		quoteLiteral(cfg.IcebergWarehouse), quoteLiteral(cfg.IcebergEndpoint))
	if clientID != "" {
		attachSQL += ", SECRET 'iceberg_secret'"
	} else {
		attachSQL += ", AUTHORIZATION_TYPE 'none'"
	}
	// When the catalog doesn't vend credentials, DuckDB must use its own S3 secret.
	if cfg.S3Endpoint != "" {
		attachSQL += ", ACCESS_DELEGATION_MODE 'none'"
	}
	// A listing of the lake's tables loads each table's schema. Lazily, the
	// columns of a table this instance had not read yet are one placeholder
	// "__" of type UNKNOWN, in information_schema.columns and in everything
	// built on it: GetTables' table schemas, and the navigators of BI tools
	// that ask with SQL (Power BI's ADBC connector). Costs up to one catalog
	// request per table not in the extension's cache, eight at a time, whenever
	// a schema's tables are scanned: information_schema, SHOW TABLES, GetTables.
	attachSQL += ", TABLE_RESOLUTION 'eager'"
	if readOnly {
		// DuckDB then refuses INSERT/UPDATE/DELETE/CREATE/DROP/ALTER against
		// the lake itself, whatever reaches the connection.
		attachSQL += ", READ_ONLY"
	}
	attachSQL += ")"
	boot = append(boot, bootStatement{labelAttach, attachSQL})

	// The namespace USE points at must exist in the catalog, and nothing
	// else creates it. DuckDB-Iceberg accepts USE of a namespace it has
	// never seen without asking the catalog, but the first table lookup
	// that misses in it (any unqualified typo) makes it ask, and a
	// "no such namespace" answer is cached instance-wide for the life of
	// the process — after which USE fails on every new connection.
	// Best-effort because a read-only catalog client may not create
	// namespaces; that deployment has to create `default` itself. The
	// read-only instance never tries: its lake is attached READ_ONLY, and
	// the main instance, booted first, has already created it.
	if !readOnly {
		bestEffort = append(bestEffort,
			bootStatement{"create schema lake.default", "CREATE SCHEMA IF NOT EXISTS lake.\"default\""})
	}
	// Make the Iceberg catalog the default so users can omit the
	// "lake.default." prefix. A connection that cannot USE it still
	// serves fully qualified queries.
	bestEffort = append(bestEffort, useLakeDefault)
	return once, boot, bestEffort
}

// labelAttach labels the ATTACH of the Iceberg catalog.
const labelAttach = "attach iceberg catalog"

var useLakeDefault = bootStatement{"use lake.default", "USE lake.\"default\""}

func runBoot(execer driver.ExecerContext, stmts []bootStatement) error {
	for _, stmt := range stmts {
		if _, err := execer.ExecContext(context.Background(), stmt.sql, nil); err != nil {
			// Deliberately reports the label, not stmt.sql: the secret
			// statements carry credentials in cleartext.
			return fmt.Errorf("boot SQL failed (%s): %w", stmt.label, err)
		}
	}
	return nil
}

func runBestEffort(execer driver.ExecerContext, stmts []bootStatement) {
	for _, stmt := range stmts {
		if _, err := execer.ExecContext(context.Background(), stmt.sql, nil); err != nil {
			slog.Error("best-effort boot SQL failed; continuing",
				slog.String("statement", stmt.label), slog.String("error", err.Error()))
		}
	}
}

// Connector returns the underlying DuckDB connector.
func (e *Engine) Connector() *duckdb.Connector {
	return e.connector
}

// ExecSQL executes SQL using a temporary connection from the connector.
// DuckDB's temporary (non-PERSISTENT) secrets and loaded extensions are
// instance-wide, so statements run here are visible to every pooled
// connection immediately.
//
// The error deliberately reports label rather than the statement text: callers
// pass credential-bearing SQL (CREATE SECRET …) and errors are logged and
// shipped to the OTLP collector — same rationale as [bootStatement].
func (e *Engine) ExecSQL(ctx context.Context, label, sql string) error {
	conn, err := e.connector.Connect(ctx)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer func() { _ = conn.Close() }()

	execer, ok := conn.(driver.ExecerContext)
	if !ok {
		return fmt.Errorf("connection does not implement ExecerContext")
	}

	if _, err := execer.ExecContext(ctx, sql, nil); err != nil {
		return fmt.Errorf("exec (%s): %w", label, err)
	}
	return nil
}

// Close shuts down the pool and the connector.
func (e *Engine) Close() error {
	e.Pool.Close()
	return e.connector.Close()
}
