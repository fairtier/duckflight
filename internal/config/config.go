package config

import "time"

// Config holds runtime configuration for the duckflight server.
type Config struct {
	// DuckDB resource limits
	MemoryLimit  string
	MaxThreads   int
	QueryTimeout string

	// Arrow connection pool
	PoolSize int

	// Iceberg catalog
	IcebergEndpoint  string // REST catalog URL (e.g. http://host:8181/catalog)
	IcebergWarehouse string // Warehouse name to ATTACH

	// Iceberg catalog auth (OAuth2) — optional, skip CREATE SECRET if empty
	IcebergClientID     string
	IcebergClientSecret string
	IcebergOAuth2URI    string

	// Storage credentials — optional, for when catalog doesn't vend credentials
	// S3-compatible storage
	S3Endpoint  string // host[:port], e.g. minio:9000 (see [ParseS3Endpoint])
	S3AccessKey string
	S3SecretKey string
	S3Region    string
	S3URLStyle  string // "path" for MinIO, "vhost" for AWS (default)
	// S3DisableSSL talks to S3Endpoint over plain HTTP. Off (TLS) unless
	// asked for, so a Config built without it never sends the S3 key in
	// the clear.
	S3DisableSSL bool

	// Extensions
	ExtensionDir string // custom extension_directory for pre-installed extensions

	// RejectClientExtensions makes the server refuse client-issued
	// INSTALL/LOAD statements. Extensions are then exclusively managed by the
	// operator (baked into ExtensionDir, loaded via boot or reconcile SQL).
	RejectClientExtensions bool

	// ReconcileSQLPath points at a SQL file (typically a mounted Kubernetes
	// Secret) that is executed instance-wide at startup and re-executed
	// whenever its content changes. Empty disables the watcher.
	ReconcileSQLPath string

	// TempDirectory enables DuckDB spilling to disk. An in-memory database
	// has no temp_directory by default, so large operations error instead of
	// degrading to disk.
	TempDirectory string
	// TempMaxMiB caps what the process spills there, all instances together.
	// A query that needs more fails. 0 is DuckDB's default, 90% of the free
	// disk. See [Config.SpillLimits].
	TempMaxMiB int

	// Metering
	MaxResultBytes int64

	// Unrestricted turns off the lockdown of the main instance and runs it
	// as DuckFlight did before 0.6: any file or URL the process can reach,
	// INSTALL/LOAD, SET of any setting, client-created secrets. Every
	// authenticated read-write client can then read the process's
	// credentials (read_text('/proc/self/environ'), the mounted Secret files)
	// and write anywhere they reach. Only for a server whose every client is
	// as trusted as its operator. See [Config.AllowedDirectories].
	Unrestricted bool

	// AllowedDirectories are the only path/URL prefixes the locked-down main
	// instance may read or write once external access is off (DuckDB's
	// allowed_directories): the warehouse, for Iceberg data and metadata
	// files. nil means ["s3://"] when an Iceberg catalog is configured and
	// nothing otherwise; narrow it to the warehouse bucket
	// ("s3://warehouse/"). The catalog endpoint is always added, and an
	// OAuth2 token URI to allowed_paths. Local directories may be listed
	// too, for a server that serves local files. Ignored when Unrestricted.
	AllowedDirectories []string

	// LoadExtensions are extensions the main instance loads at boot, before
	// the lockdown, from ExtensionDir (the server image's set plus an extras
	// image). Nothing can be installed, loaded or autoloaded afterwards, so
	// an extension a query needs must be named here. iceberg, httpfs and avro
	// are loaded without being named when an Iceberg catalog is configured.
	LoadExtensions []string

	// ReadOnly enables read-only sessions, served by a second, hardened
	// DuckDB instance. nil (the default) disables them: no second instance
	// is created and a read-only request is refused.
	ReadOnly *ReadOnlyConfig
}

// ReadOnlyConfig sizes and confines the DuckDB instance behind read-only
// sessions. It shares the Iceberg/S3 settings of the main Config.
type ReadOnlyConfig struct {
	// PoolSize is the connection pool of the read-only instance. 0 means
	// the main PoolSize.
	PoolSize int
	// MemoryLimit is the read-only instance's own buffer pool. "" means the
	// main MemoryLimit. The two instances do not share memory, so the
	// process can use up to the sum of both.
	MemoryLimit string
	// AllowedDirectories are the only paths/URL prefixes the read-only
	// instance may open once external access is disabled (DuckDB's
	// allowed_directories). Iceberg metadata and data files are read through
	// it, so it must cover the warehouse location. nil means ["s3://"] when
	// an Iceberg catalog is configured and nothing otherwise; narrow it to
	// the warehouse bucket (e.g. "s3://warehouse/") where possible. The
	// Iceberg catalog endpoint is always added to it, and the OAuth2 token
	// URI, if set, to allowed_paths as that exact URL.
	AllowedDirectories []string
	// IcebergClientID and IcebergClientSecret are the read-only instance's
	// own catalog client, so that the catalog, and not only DuckDB, refuses
	// its writes: give it a principal the catalog lets read and nothing else.
	// Empty means the main instance's client (Config.IcebergClientID), as
	// before. Both or neither; the token endpoint is the main one.
	IcebergClientID     string
	IcebergClientSecret string
	// RetryInitial and RetryMax bound the wait between attempts to boot the
	// read-only instance when it fails to boot: the server starts without
	// it, and the wait doubles from RetryInitial up to RetryMax. 0 means 5s
	// and 5m.
	RetryInitial time.Duration
	RetryMax     time.Duration
	// RefreshCatalogClient, when set, reads the read-only client's id and
	// secret again before each retried boot, so that a credential corrected
	// after the server started (a mounted Secret the kubelet updates) is
	// picked up without a restart.
	RefreshCatalogClient func() (id, secret string, err error)
}

// CatalogClient is the OAuth2 client an instance signs in to the Iceberg
// catalog with: the read-only instance's own when it has one, otherwise the
// main instance's.
func (c *Config) CatalogClient(readOnly bool) (id, secret string) {
	if readOnly && c.ReadOnly != nil && c.ReadOnly.IcebergClientID != "" {
		return c.ReadOnly.IcebergClientID, c.ReadOnly.IcebergClientSecret
	}
	return c.IcebergClientID, c.IcebergClientSecret
}

// DefaultConfig returns a Config with sensible defaults for development.
//
// Listen addresses, auth and rate limiting are deliberately absent: they are
// read from the environment in cmd/server and never travel through Config.
// Fields that look like they configure something but are read nowhere are a
// trap — setting AuthTokens here once looked like it would gate access.
func DefaultConfig() *Config {
	return &Config{
		MemoryLimit:  "512MB",
		MaxThreads:   4,
		QueryTimeout: "30s",
		PoolSize:     4,
	}
}
