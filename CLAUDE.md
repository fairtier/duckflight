# DuckFlight - Project Guide

## What is this

A Flight SQL server backed by DuckDB with native Apache Iceberg support.
Standard Flight SQL clients (ADBC, JDBC, Python, Go) connect and query Iceberg
tables over gRPC. One deployment per tenant, stateless compute, horizontally
scalable.

## Build & Test

```bash
# Link DuckDB as the image does: official archives without tpch/tpcds (Linux)
export CGO_LDFLAGS="$(internal/duckdblink/link.sh "$HOME/.cache/duckflight-link")"

# Build (CGO required, gcc must be available)
go build -tags="duckdb_arrow duckdb_use_static_lib" -o duckflight ./cmd/server

# Unit + protocol tests: every package but ./test/ (CI's Test job)
go test -tags="duckdb_arrow duckdb_use_static_lib" -race -count=1 \
  $(go list -tags="duckdb_arrow duckdb_use_static_lib" ./... | grep -Ev '^github.com/fairtier/duckflight/test(/|$)')

# Integration tests: Iceberg lake in testcontainers (requires Docker)
go test -tags="duckdb_arrow duckdb_use_static_lib" -race -count=1 -timeout=10m ./test/...

# SQLAlchemy + ADBC and JDBC clients against the server (requires Docker)
go test -tags="duckdb_arrow duckdb_use_static_lib sqlalchemy_integration" -race -count=1 -timeout=20m ./test/...

# Lint (.golangci.yml sets the build tags)
golangci-lint run
```

The `duckdb_arrow` build tag is **always required** — it enables the Arrow C
Data Interface in go-duckdb.

`duckdb_use_static_lib` plus `CGO_LDFLAGS` from `internal/duckdblink/link.sh`
is what the image and CI's Test, Integration and SQLAlchemy jobs use: DuckDB's
official prebuilt archives (from the `go.duckdb.org/libduckdb/<platform>`
module go.sum pins) without `libtpch_extension.a` and `libtpcds_extension.a`,
plus `internal/duckdblink/loader/static_extension_loader.c`, upstream's loader
minus those two. The TPC generators are under the TPC EULA, not an open source
license, and nothing here uses them. Without the tag the default prebuilt link
still works (and is the only option off Linux), but it is not what ships. On a
DuckDB bump, `internal/duckdblink`'s test fails if upstream's loader changed:
update the committed loader, and check the license of any new extension. The
Dockerfile also fails the build if `nm` finds a tpch/tpcds/dbgen symbol. The
tag no longer means "iceberg is compiled in": that design (a DuckDB source
build) was replaced by downloading the official extensions, and the engine
always runs `INSTALL`/`LOAD`.

## Architecture

```
cmd/server/main.go           Entry point, env config, graceful shutdown
internal/
  config/config.go           Config struct + DefaultConfig()
  duckdblink/                link.sh + loader/: CGO_LDFLAGS linking DuckDB without tpch/tpcds (the shipped link)
  engine/
    engine.go                DuckDB connector lifecycle, boot SQL, Iceberg ATTACH, main-instance lockdown
    pool.go                  Bounded channel-based ArrowConn pool
    ingest.go                Bulk ingest through DuckDB's query appender (ArrowConn.Ingest, ColumnDefs)
    typename.go              DuckDB logical type → SQL type name, for the table ingest creates
    readonly.go              Hardened read-only DuckDB instance (ext access off, lake READ_ONLY, config locked); allowlists + hardenSQL shared with the main instance
    metrics.go               Per-pool instruments (idle/max gauges, acquire duration, recycle counters)
  notices/                   Generator for the image's THIRD_PARTY_NOTICES (build tool, not linked into the server)
  otelutil/otelutil.go       Shared OTel scope name, Tracer()/Meter(), span error recording
  telemetry/telemetry.go     OTel SDK setup: OTLP traces/logs, Prometheus metrics, stderr logs
  sqlguard/                  Parser-based statement policy (read-only allowlist, extension statements) on an isolated DuckDB instance
  auth/middleware.go         Bearer token flight.ServerMiddleware (own header parsing, not arrow-go's); resolves the sid (JWT claim → cookie → none)
  auth/jwt.go                HS256 token mint/verify with sid (session id) claim
  auth/cookie.go             HMAC-signed session cookie mint/verify/parse (Flight arrow_flight_session_id)
  auth/strength.go           Secret strength estimate behind the startup WARN for weak AUTH_TOKENS / AUTH_READONLY_TOKENS / AUTH_JWT_SECRET
  ratelimit/                 auth.Throttle: per-principal limit after auth, failed-login limit per client × user name before the password check (bounded keyed buckets)
  session/manager.go         Pins one DuckDB connection per Flight session, idle reaper
  session/metrics.go         Per-manager instruments (active gauge, created/evicted counters)
  server/
    server.go                DuckFlightSQLServer (embeds flightsql.BaseServer), SqlInfo registration, CloseSession → session.Manager.Close
    statements.go            GetFlightInfoStatement, DoGetStatement, DoPutCommandStatementUpdate, GetSchemaStatement; acquireConn routing
    prepared.go              CreatePreparedStatement, ClosePreparedStatement, DoGet/DoPut prepared
    parameters.go            Parameter schema of prepared statements, and converting values bound in those types
    transactions.go          BeginTransaction, EndTransaction — bind to session conn when present, pool conn otherwise
    readonly.go              plane (engine + sessions) routing by identity, read-only statement check
    readonly_boot.go         read-only plane that may boot after the server: retried with backoff, Unavailable until up, ReadOnlyReady()
    metadata.go              DoGetCatalogs, DoGetDBSchemas, DoGetTables, DoGetTableTypes
    primarykeys.go           DoGetPrimaryKeys via duckdb_constraints()
    foreignkeys.go           DoGetImportedKeys, DoGetExportedKeys, DoGetCrossReference
    xdbctypeinfo.go          DoGetXdbcTypeInfo (23 DuckDB types mapped to JDBC types)
    metering.go              OTel instruments + meteredReader (row/byte counting incl. nested/dictionary data, max limit)
    tracing.go               Span attribute keys and their conventions
    recovery.go              Panic-recovery flight.ServerMiddleware (outermost)
    logging.go               loggingServer wrapper, GRPCLoggingMiddleware
test/
  iceberg_integration_test.go  Full-stack tests with testcontainers (Postgres, MinIO, Lakekeeper)
scripts/                   SQL run by hand against a catalog (README, "Upgrading from DuckDB 1.5")
```

## Key Design Decisions

**Per-client sessions.** When a request carries an authenticated session id
(`auth.SessionIDFromContext`), every RPC for that client routes to a single
DuckDB connection pinned by `session.Manager`. Sid precedence: a
handshake-issued JWT's `sid` claim (a per-handshake UUID) → a valid echoed
session cookie (`sid = sha256(cookieID ‖ binding)`) → none. The cookie
(`arrow_flight_session_id`, HMAC-signed, minted in `auth/cookie.go`) is
client-opt-in (ADBC `adbc.flight.sql.rpc.with_cookie_middleware`, JDBC default
on). A token without it has **no session**: never derive one from the peer
address, because L7 proxies put many clients on one upstream connection and not
all of them add a header that says so. `BeginTransaction` without a session
opens the one named by the cookie being offered (`Identity.NewSessionID`), which
only the transaction handle leads to unless the client keeps the cookie; a lone
SQL `BEGIN` is refused. `internal/auth/nosession_test.go` pins all of this over
one shared connection. The cookie's binding
is the raw token for static tokens but `issuer+subject` for OIDC, so OAuth
token refresh keeps the session. Forged/foreign cookies read as absent (the
sid mixes in the token/subject, so forging only selects among the forger's own
sessions). arrow-go's `flight/session`
middleware was deliberately not used: no TTL, unbounded store growth from
non-echoing clients, panics on store errors, no identity binding. Envoy
stickiness still hashes the `authorization` header (one token → one pod); the
cookie splits sessions *within* the pod. This makes DuckDB-native
`BEGIN`/`COMMIT`/`ROLLBACK`, `CREATE TEMP TABLE`, `SET` (unrestricted only), `PRAGMA`, `ATTACH`,
and prepared statements behave the way standard SQL clients (SQLAlchemy, ADBC
DBAPI with `autocommit=False`, JDBC) expect. Anonymous (no-auth) requests fall
back to one-shot pool borrowing. Sessions idle longer than the resource TTL
(`max(10m, 2 × QUERY_TIMEOUT)`) are reaped on a 1-minute tick; an RPC arriving
on a reaped session gets a fresh one, but an open transaction bound to it fails
with `FailedPrecondition` rather than silently continuing in autocommit. When
the pool is empty, a new caller takes an idle session's connection: any session
without an open transaction first, one with a transaction only after a minute
idle. If idle transactions hold the whole pool, the caller gives up after 30s
with `ErrHeldByTransactions`. See
[internal/session/manager.go](internal/session/manager.go).

**Ended sessions replace their connection, so boot SQL runs all the time.** A
session's connection is destroyed when it ends, and every client that doesn't
echo the cookie or close its session (one gRPC connection per query, as
workspace-api does) costs one replacement per query. A boot statement DuckDB
refuses later therefore empties the pool: `SET temp_directory` did, once any
query had spilled. Such settings go in `bootPlan`'s `once`. Independently, a
failed replacement is retried (1s doubling to 30s) until it works, and
`Acquire` fails with `ErrConnectionsMissing` after 30s while any are missing. A
pool that is only busy still waits without a limit. See
`internal/engine/pool_replace_test.go`.

**One query must not take the server down.** Three limits work together, and
each covers what the others miss. `memory_limit` counts what DuckDB has in use,
not what its allocator keeps after a free; `allocator_background_threads` gives
that back, or the process grows with every large query until the container is
killed. `TEMP_DIRECTORY_MAX_MIB` stays below the spill volume's size, because
Kubernetes evicts the pod when the volume is full. A query over a limit gets
`ResourceExhausted` with advice (`queryError`), not DuckDB's text, which suggests
raising the limit. Percentages and the spill limit are totals for the process,
shared with the read-only instance ([internal/config/memory.go](internal/config/memory.go)).

**The main instance is locked down too** (`NewEngine`, unless
`UNRESTRICTED_ENGINE`). Read-write clients may change the lake but not have the
server's reach: before this, `read_text('/proc/self/environ')` on the main
instance returned the catalog secret, the S3 key and the server's own tokens,
and `COPY … TO` reached any bucket the key did. The first connection boots
everything (all SETs, explicit `INSTALL`/`LOAD` of iceberg, httpfs, avro and
`LOAD_EXTENSIONS` — nothing autoloads afterwards —, secrets, ATTACH, then
`hardenSQL` with `ALLOWED_DIRECTORIES` + the catalog); every later connection
re-runs only the ATTACH (`IF NOT EXISTS`) and the best-effort CREATE SCHEMA/USE, never a SET, which
the lock refuses. Empirics on DuckDB 2.0.1, pinned by
`internal/engine/locked_test.go` and `test/iceberg_locked_test.go`: once
external access is off DuckDB itself refuses `SET enable_external_access`,
`allowed_directories`, `allowed_paths`, `temp_directory`,
`allow_unredacted_secrets`, `allow_community_extensions` even without the
lock; `lock_configuration` adds every other setting, `http_proxy` being the one
that matters, plus `RESET` and `enable_profiling()`/`enable_logging()`, but
also a client's harmless `SET TimeZone` (accepted cost; `USE` and `SET
VARIABLE` still work). It does **not** stop `CREATE SECRET`, and a client's
`http` secret with `HTTP_PROXY` scoped to the catalog URL routes the server's
own requests through the client's proxy (measured), so
`checkClientStatement` refuses any non-SELECT/DML statement containing the word
`SECRET`: DuckDB types CREATE SECRET as CREATE and the guard instance cannot
prepare it without the type's extension, so a keyword match is the only sound
test (it over-refuses `CREATE TABLE secret`). ATTACH/DETACH are refused the
same way: an `ATTACH 'other_wh' AS x (TYPE iceberg, ENDPOINT '<our catalog>')`
naming no secret picks the server's iceberg secret by type (found in review,
reproduced), and attachments are instance-wide, so a client could replace
`lake` for everyone. `duckdb_extensions()` fails on a
locked instance (it lists the extension directory). Credentials: env vars stay
in `/proc/self/environ` after `os.Unsetenv` (it edits libc's list, not the
kernel's copy), so the chart passes `<NAME>_FILE` paths
(`cmd/server/secrets.go`); the server still unsets them and every `AWS_*`
variable, because httpfs copies `AWS_*` into `s3_*` settings that
`current_setting('s3_secret_access_key')` returns in clear even under the
lock. Secret files left on disk are safe for the same reason
`/proc/self/environ` is: no local path is allowed. Read-once-and-unlink was
rejected: a container restart (OOM kill, liveness) re-runs no init container,
so the secret would be gone.

**No persistent secrets, unrestricted included.** Every instance opens with
`allow_persistent_secrets=false` (`mainDSN`, `readOnlyDSN`), and `bootPlan`'s
`once` starts the secret manager (`SELECT count(*) FROM duckdb_secrets()`) before any client
statement. Both halves matter, measured on DuckDB 2.0.1: the DSN alone is only a
default, and a client's `SET allow_persistent_secrets = true` before the manager
first runs is accepted, after which `CREATE PERSISTENT SECRET` writes to
`~/.duckdb/stored_secrets` and the secret stays for the life of the process
(the next start, with the DSN, does not load it; before 0.6.3 the unrestricted
instance had no DSN and did). Once the manager runs,
DuckDB refuses any change to it ("Changing Secret Manager settings after the
secret manager is used"), `secret_directory` included, with or without
`lock_configuration`. The unrestricted instance used to open with no DSN at all.
`internal/engine/persistent_secrets_test.go` plants a secret file in `$HOME`
and pins all of it on both modes.

**Read-only sessions are a second DuckDB instance.** A request whose identity
is read-only (`AUTH_READONLY_TOKENS`, `AUTH_READONLY_USERS`, or the
`x-duckflight-read-only: true` header, which can only restrict) is routed to a
separate *plane* — its own engine, pool and session manager — on an instance
that, after booting like the main one with the lake attached `READ_ONLY`, sets
`allowed_directories`, `enable_external_access=false` and
`lock_configuration=true`. Those are instance-wide and one-way, hence a second
instance rather than a second pool. Every SQL-bearing RPC first runs
`sqlguard.CheckReadOnly`: exactly one statement as `duckdb_extract_statements`
splits the original text (a script is refused whole), then
`json_serialize_sql` (which only serializes SELECT nodes) on the guard's own
isolated instance, then an AST walk — table functions by allowlist, a scalar
denylist, no path-like replacement scans, and no qualified name that DuckDB
joins into a file name and that names no table (`FROM data.csv` is schema
`data`, table `csv`; `namesFile`, its file-type list reviewed on every DuckDB
upgrade like the function allowlist). Such a name is resolved on the plane's
own instance (`DuckFlightSQLServer.tableResolver` → `ArrowConn.BindsTable`),
so a real lake table `raw.json` stays readable: never refuse a correct query
for its name. A failed probe is a miss only if the name is no view
(`duckdb_views()` lists views without binding them) and DuckDB's error *type*
says so (`bindsNothing`): a view over a dropped table fails with the same
Catalog error "Table with name t does not exist!" a missing name gets, so
neither the message nor the type alone tells them apart, and such a view must
surface its own bind error. `EXPLAIN` is the one place the guard
lexes by hand, and it lexes nothing but ASCII whitespace and the keyword: a
comment lexer there once ended `--` at `\n` only while DuckDB also ends it at
`\r`, and checked a different statement than the engine ran.
Transactions remember their plane; a request may only use a transaction of
its own plane. No read-only setting ⇒ no second instance and no behavior
change; a read-only request without the instance ⇒ `FailedPrecondition`.
Empirics behind the design (all pinned by tests): Iceberg reads, including
tables created after the lockdown, keep working because the catalog endpoint
is always appended to `allowed_directories`, and an explicit OAuth2 token URI
to `allowed_paths` — since DuckDB 2.0.1 the REST catalog's HTTP requests are
checked against them like S3 object reads are, where 1.5 let them bypass it.
The token URI must be an exact path: DuckDB appends `/` to every
`allowed_directories` entry, which refused the token URL itself and broke the
first token refresh (`TestReadOnlyTokenRefreshAfterLockdown`). The catalog
prefix also lets `iceberg_metadata('<url>')` send token-less requests anywhere
under it (README, Known gaps). `allowed_directories` permits writes too (COPY
TO an allowed prefix succeeds), so the parser check is not optional; spilling still works
(temp_directory is implicitly allowed); `disabled_filesystems='LocalFileSystem'`
breaks spilling; external access off at open time prevents loading the
extensions at all; the read-only instance must `LOAD httpfs/avro` explicitly
because nothing can be autoloaded after the lockdown.

**`acquireConn` precedence** (`internal/server/statements.go`):
1. explicit Flight transaction (`txnID != ""`) → the txn's pinned conn,
2. session id in ctx → the session's pinned conn (lock held for the call),
3. otherwise → one-shot pool conn, always replaced afterwards: the statement
   type does not tell whether SQL changed a setting (`FROM enable_profiling()`
   is a SELECT).

**Query execution flow.** `GetFlightInfoStatement` caches the query under a
random handle. `DoGetStatement` looks it up (the entry stays, so a
single-endpoint DoGet retry works), claims it for execution via
`tracker.Start` — which refuses a handle a `CancelFlightInfo` already
cancelled — and streams Arrow batches via a channel.

**Transaction snapshot.** `BeginTransaction` forces snapshot initialization with
`SELECT 0 FROM duckdb_tables() LIMIT 0` immediately after `BEGIN`, because
DuckDB defers snapshot to first statement otherwise.

**Errors invalidate transactions.** As of DuckDB 2.0.1 every error inside an
explicit transaction invalidates it: a syntax error (`SELEC 1`), a misspelled
table or column, a failed cast. 2.0.0 still spared syntax errors
(duckdb/duckdb#27292); on 1.5 only the conversion kind invalidated. That is
`default_transaction_invalidation_policy`, left at its default
`ALL_ERRORS_INVALIDATE_TRANSACTION`; `SYNTACTIC_ERRORS_DO_NOT_INVALIDATE` is the
1.5-like value. `STANDARD_POLICY` is accepted but behaves like the default.
`TestInvalidationPolicy` pins all of this.

Every later statement fails until a ROLLBACK, and a COMMIT succeeds silently and
discards the writes. So `ArrowConn.TransactionState` reads an invalidated
transaction as a state rather than a probe failure, or a client could never roll
it back; a COMMIT of one, SQL or Flight, rolls back and returns `Aborted` rather
than report success, in any spelling (`leadingKeyword`); and any statement that
fails on the aborted state returns `FailedPrecondition`, as do BEGIN and scripts.
Flight handles opened before such a rollback are dead from then on: statements
and commits return `Aborted` and a rollback is an OK no-op, because running on the
connection would autocommit, or touch a newer transaction. A client's own SQL
ROLLBACK does not kill handles, since dialects issue it around a handle they keep
using. Server-internal statements must not be allowed to fail on a client's
connection, which is why the schema probes check `ArrowConn.HasProbeableSchema`
first: it rules out by statement type what can't be wrapped, then asks
`json_serialize_sql`, which reports a parser error as a value instead of raising
it, whether the wrapped probe parses (`SELECT 1;`, a trailing line comment,
`PRAGMA` and real scripts don't). Classifying itself can't avoid it: a client
statement that doesn't prepare invalidates the transaction when it is
classified, exactly as running it would.

**Parquet NaN, and Iceberg format v2.** DuckDB 2.0 trusts a Parquet file's
min/max to bound every FLOAT/DOUBLE value unless the file has a `nan_count`, and
the writers of our tables (pyarrow under dlt and pyiceberg, DuckDB 1.5) write
none while leaving NaN out of min/max. So boot runs `SET GLOBAL
parquet_can_have_nan = true` on both instances, or `isnan(x)`, `x = 'NaN'` and
`x > 100` skip the row groups holding a NaN (`TestParquetNaNOutsideStatistics`).
Tables DuckFlight creates are Iceberg format v2 with Parquet position deletes,
which every other reader of the lake still reads; `TestIceberg_FormatVersion2`
fails if a DuckDB bump starts writing v3 or deletion vectors.

**DuckDB 1.5 deletes on partition-evolved tables.** DuckDB 1.5.x filed every
position delete under the partition spec current at `DELETE` time; DuckDB 2.0
applies a delete only to data files of its own spec, so rows deleted from files
written under an earlier spec read as live again. Nothing in the server can tell.
`scripts/` holds the SQL that lists such rows and deletes exactly them again on
2.0 (by data file and position), and the README section "Upgrading from DuckDB
1.5" holds the runbook and its limits.

**Connections are never pooled dirty.** Every statement run on a client's
behalf is classified by DuckDB's parser first (`ArrowConn.ClassifyStatement`);
anything that leaves connection-local state behind — `BEGIN`, `SET`, `PRAGMA`,
`ATTACH`, DDL — marks the connection dirty, and `ArrowPool.Release` destroys a
dirty connection and boots a replacement instead of reusing it. Closing is what
makes it airtight: DuckDB rolls back the open transaction and drops temp
objects and setting overrides when the connection goes away. Without this, a
client that vanishes mid-transaction hands the next borrower a connection still
inside its transaction — `shouldSkipTxnControl` then skips that client's
`BEGIN` as redundant and the two silently share one transaction. Plain
SELECT/INSERT/UPDATE/DELETE never marks a connection dirty, so the hot path
still costs nothing.

**Classifying must not execute.** duckdb-go's `PrepareContext` runs every
statement of multi-statement SQL but the last, so classification uses its plain
`Prepare`, which refuses such SQL without running it. That refusal reads as
`STATEMENT_TYPE_MULTI`: dirty, and no transaction intent, so a script's own
BEGIN/COMMIT run as written. Two consequences: scripts aren't atomic, so a
failure midway keeps what the earlier statements did in autocommit, and bound
parameters re-run the leading statements once per row. Policy checks that
must see inside a script (`REJECT_CLIENT_EXTENSIONS`, read-only sessions) use
`internal/sqlguard`, which splits and classifies on its own isolated DuckDB
instance instead of on the serving connection.

**Bulk ingest goes through DuckDB's query appender, not an Arrow view.**
`DoPutCommandStatementIngest` hands each batch to `ArrowConn.Ingest`
([internal/engine/ingest.go](internal/engine/ingest.go)): DuckDB converts it
with its own Arrow reader (`duckdb_data_chunk_from_arrow`) and a query
appender runs `INSERT INTO <target> SELECT * FROM __ingest_rows` over the
chunks, in the connection's current transaction. The rows exist only inside
that statement. The earlier way, duckdb-go's `Arrow.RegisterView`, failed for
every target on every workspace: DuckDB's C API creates that view as a
*persistent* one in the default database, which is the Iceberg catalog, and
Iceberg refuses views. Moving the view to `memory` instead would have broken
ingest inside a transaction (DuckDB lets a transaction write to one database
only, and creating the view is a write); `temp` refuses a non-temporary view.
The appender takes DML only, so a new table is created first with
`CREATE TABLE IF NOT EXISTS <target> (<ColumnDefs>)`: the types are DuckDB's
own conversion of the Arrow schema, spelled out by `typename.go`;
`TestColumnDefsMatchDuckDB` holds them equal to `CREATE TABLE … AS` over the
view. The statement runs about every `IngestFlushRows` (102,400) rows, below
DuckDB's own appender flush size so the returned count stays exact, or
`IngestFlushBytes` (64 MiB, counted value by value as DuckDB holds the rows:
Arrow's buffer sizes undercount dictionaries, run-end encoding and shared
string views), whichever comes first, and once at
the end — one Iceberg commit per run, not per Arrow batch. The byte cap is not
optional: the appender's rows live in DuckDB's default allocator, outside
`memory_limit` and unable to spill, so a row cap alone let wide rows grow the
process far past the limit. The statement is bound only when it first runs,
so a missing target table shows up there, not on the first batch.

**Prepared statements.** Query-string-based with bind parameters applied at
execute time (`DoGetPreparedStatement` binds the last parameter row through
DuckDB's positional bind; `DoPutPreparedStatementUpdate` loops all rows). One DoPut binds at most
`maxParamRows` (100,000) rows and `maxParamBytes` (16 MiB of Arrow data), else
`ResourceExhausted`: the rows are kept as Go values with the statement until it
is closed or reaped, and bulk loading belongs to ingestion. A
statement created inside a Flight transaction records its `transaction_id` and
executes on that transaction's connection, so a rollback actually undoes it.
The schema probe wraps the query in `SELECT * FROM (…) LIMIT 0` rather than
appending `LIMIT 0`, which would land inside a trailing line comment and
execute the statement at prepare time.

**Parameters are described only to the JDBC driver, and not as DuckDB types.**
The driver has exactly the parameters the server describes, and converts each
value to the described Arrow type without checking that it fits. `paramArrowType`
([internal/server/parameters.go](internal/server/parameters.go)) therefore
describes a type that the driver fills in without changing the value: integers
as int64 (it cuts a long to 32 bits), DECIMAL as a decimal of the same scale,
timestamps in milliseconds (it ignores the unit), TIMESTAMPTZ as text (it drops
the zone), and text where DuckDB doesn't know. Never describe a DECIMAL or
HUGEINT as a double, although only that takes every Java number: the driver
rounds there, the server can't see it, and DuckDB then computes the whole
expression in DOUBLE, the column included. HUGEINT is not a DECIMAL(38,0)
because that takes no `setLong`.

Other clients must get no description, no `is_update` and no result schema that
they didn't get before: Go's `database/sql` over ADBC refuses any value that is
not of exactly the described type (`TestDatabaseSQLParameters`). `isJDBCDriver`
goes by the user agent, which the driver sends since 19.0.0; without it, a client
is treated as any other. A described field can carry its DuckDB type in the
metadata, the driver sends that back with the values, and only then does
`restoreParam` convert them. `describeParams` costs one more prepare, only for
SQL with a `?` or `$` in it.

The README prints SQL forms and driver messages for decimals.
`JdbcParameters.java` runs every one of them, so change both together.

**Metadata queries.** Use `information_schema` and `duckdb_constraints()`, and
route through `acquireConn` like every other statement so a session's temp
tables and a transaction's snapshot are visible. Per the Flight SQL spec, an
omitted catalog/schema filter does *not* narrow the result — narrowing to
`current_database()` would hide ATTACHed catalogs, so the Iceberg lake would
never appear in a client's schema tree.

The lake is attached with `TABLE_RESOLUTION 'eager'`. The default, lazy, lists
a table this DuckDB instance has not read yet with one placeholder column `__`
of type `UNKNOWN`, in `information_schema.columns` and so in GetTables' table
schemas too: a BI tool browsing a cold instance (after a restart; the read-only
instance for any table only the main one has touched) saw one column of unknown
type. Eager costs up to one catalog request per uncached table when tables are listed.
`TestIceberg_ColumnsOfUnreadTable` fails without it. GetTables' table schema
maps `information_schema` type names to the Arrow type a query of the column
returns, and must keep agreeing with it (`TestTableSchemaMatchesQuery`): ODBC's
SQLColumns, which Excel's navigator uses, reads it, and takes a decimal's size
and digits only from the `ARROW:FLIGHT:SQL:PRECISION`/`SCALE` keys (for a
result set, only the digits: the width is always 19).

The same ODBC driver (26.0.1) runs every statement prepared, takes the result
columns from the FlightInfo of `GetFlightInfoPreparedStatement`, and crashes
the host application (Excel) when that has no schema. ADBC instead refuses a
stream whose schema differs from that one, so `preparedResultSchema` probes
afresh on the connection DoGet will use, takes the column names from DuckDB's
prepare of the query itself (the probe's subquery renames duplicates: `a, a`
becomes `a, a_1`), adds the decimal keys, and leaves the schema out when
parameters are bound or anything doesn't add up (`TestPreparedFlightInfoSchema`).
It also derives `SQL_CATALOG_USAGE` from `SqlInfoCatalogsSupportedActions`, so
that one is registered (as 0: no procedures, indexes or privileges).
What the driver can't do is in the README's "Excel and Power BI".

**Write serialization.** `Engine.WriteMu` mutex exists but is currently unused
in shipping code. DuckDB handles single-writer semantics per connection.

**Middleware order** (`cmd/server/main.go`): recovery (outer) → logging → auth
(inner), with rate limiting inside auth. Recovery is outermost because gRPC does not recover
handler panics — one panic anywhere below it would otherwise kill the process
and every in-flight query with it. It covers the handler's goroutine only: every
goroutine that feeds a DoGet stream defers `recoverStream` as well, and code
there must not assert a concrete Arrow string type, because a client's own
`SET produce_arrow_string_view`/`arrow_large_buffer_size` changes what DuckDB
returns on its session (`stringColumn`, `conformColumns`). Health
RPCs bypass both auth and the rate limits: probes can't carry tokens, and
shedding a probe turns a load spike into a restart loop.

**Rate limits live inside auth** (`auth.Throttle`, implemented by
`internal/ratelimit`). There used to be one global bucket *above* auth, so that
signature checks were limited too; the 2026-12-19 audit found that it let a
client with no credential spend the whole budget and lock out every user. Both
limits now need what only auth knows. The per-principal limit
(`RATE_LIMIT_RPS`/`BURST`) runs after a credential succeeded, keyed by user
(`user:<name>`, Handshake and issued tokens alike), OIDC subject or static-token
digest (all static tokens share the subject `static`). The failed-login limit
(`RATE_LIMIT_AUTH_FAILURE_*`) covers Basic Handshakes only, keyed by client
address × configured user name (unknown names share one key): a check takes a
token before it runs and a success refunds it, so only wrong passwords spend
it, and an exhausted key is refused *before* the password is checked. Two
designs were tried in review and dropped. **A key of peer address alone** was
the global lockout again, because a workspace's DuckFlight sits behind Traefik
and every external client has Traefik's address. **Exempting a password that
had logged in recently** answered guesses at full speed (refused if wrong,
accepted if right): nothing the submitted password decides may exempt it. The
client address is the TCP peer, or behind `RATE_LIMIT_TRUSTED_PROXIES` the
right-most `x-forwarded-for` hop that is not a trusted proxy; unset, it is the
proxy's, and a guesser can lock a user's Basic logins out for everyone behind
it. Bearer tokens are not limited before the check because they can't be
guessed; rejecting junk is cheap and keyfunc limits JWKS refreshes on an
unknown `kid` to one per 5 minutes. The buckets are hand-rolled, not
`x/time/rate`, because `Reservation.Cancel` restores nothing once its time has
passed, which is always the case after a check (`TestKeysBounded` pins the
bounds).

**Startup waits for other services** (`cmd/server/wait.go`). The engine needs
the catalog and its token endpoint to start, and `OIDC_ISSUER` if set. The
server waits up to 10 minutes for them to answer before it listens, because
exiting adds the orchestrator's growing back-off to the outage. Any HTTP answer
except 502, 503 and 504 ends the waiting, so wrong credentials still fail at
once. A wrong host name looks like a service that is not up yet and fails only
after the 10 minutes.

**Probes** (`helm/duckflight/templates/deployment.yaml`): the startup probe
allows 15 minutes, longer than that waiting. Liveness allows 5 minutes without
an answer, because on a machine stalled by memory or disk pressure a restart
makes the outage longer.

## Key Dependencies

| Package                                       | Version | Purpose                                  |
|-----------------------------------------------|---------|------------------------------------------|
| `github.com/apache/arrow-go/v18`              | v18.9.0 | Arrow types, Flight SQL server framework |
| `github.com/duckdb/duckdb-go/v2`              | v2.20001.0 | DuckDB driver with Arrow interface (DuckDB 2.0.1) |
| `github.com/prometheus/client_golang`         | v1.25.0 | Prometheus metrics                       |
| `google.golang.org/grpc`                      | v1.86.0 | gRPC framework                           |
| `github.com/apache/arrow-adbc/go/adbc`        | v1.12.0 | ADBC driver (used in tests)              |
| `github.com/testcontainers/testcontainers-go` | v0.45.0 | Docker containers for integration tests  |

## Observability

Everything goes through OpenTelemetry
([internal/telemetry/telemetry.go](internal/telemetry/telemetry.go)): metrics
are always exported to Prometheus on `METRIC_ADDR`, and traces plus logs go to
an OTLP collector when `OTEL_EXPORTER_OTLP_ENDPOINT` is set (logs also always go
to stderr via the `otelslog` bridge). Every package reports under one
instrumentation scope, `duckflight` ([internal/otelutil](internal/otelutil)).

The stderr lines are one JSON object per record from the `stdoutlog` exporter.
Since its stable v1.48.0 they use OpenTelemetry's non-OTLP representation:
`"Body":"query failed"`, `"Attributes":[{"rows":3}]`, and `Resource` as an
object. Before, values were typed wrappers (`"Body":{"Type":"STRING","Value":...}`,
`{"Key":"rows","Value":{"Type":"INT64","Value":3}}`). Upstream keeps the right
to change this format, so nothing should parse it; a consumer that needs fields
takes the OTLP log export instead.

### Metrics

Names below are the exported Prometheus names; the OTel instrument names are
the dotted equivalents. `flightsql.*` is protocol-level, `duckflight.*` is the
infrastructure underneath it.

| Metric                                    | Type      | Labels                                        |
|-------------------------------------------|-----------|-----------------------------------------------|
| `flightsql_queries_total`                 | Counter   | `status` (ok/error/timeout/canceled)          |
| `flightsql_query_duration_seconds`        | Histogram | —                                             |
| `flightsql_bytes_streamed_total`          | Counter   | —                                             |
| `flightsql_result_size_bytes`             | Histogram | — (per-result size, not a total)              |
| `flightsql_rows_streamed_total`           | Counter   | —                                             |
| `flightsql_rows_affected_total`           | Counter   | `operation` (update/prepared_update/ingest)   |
| `flightsql_active_queries`                | Gauge     | —                                             |
| `flightsql_transactions_total`            | Counter   | `action` (begin/commit/rollback/reaped)       |
| `flightsql_transactions_active`           | Gauge     | —                                             |
| `flightsql_prepared_statements_active`    | Gauge     | —                                             |
| `flightsql_ratelimit_rejected_total`      | Counter   | `limit` (principal/auth_failure)              |
| `duckflight_pool_connections_idle`        | Gauge     | —                                             |
| `duckflight_pool_connections_max`         | Gauge     | —                                             |
| `duckflight_pool_acquire_duration_seconds`| Histogram | —                                             |
| `duckflight_pool_connections_recycled_total` | Counter | `reason` (dirty/discarded)                   |
| `duckflight_pool_connections_lost_total`  | Counter   | — (failed replacement attempts; each is retried) |
| `duckflight_pool_connections_missing`     | Gauge     | — (not replaced yet; above 0 the pool is short) |
| `duckflight_sessions_active`              | Gauge     | —                                             |
| `duckflight_sessions_created_total`       | Counter   | —                                             |
| `duckflight_sessions_evicted_total`       | Counter   | `reason` (closed/reaped/reclaimed/shutdown)   |

The `duckflight_pool_*` and `duckflight_sessions_*` series of the read-only
instance carry `pool="read_only"`; the main instance's series have no `pool`
label, so a deployment without read-only sessions exports exactly what it did.

The gauges are OTel observable instruments whose callbacks read live server
state; each is unregistered when its pool/manager/server closes, so a shut-down
component stops reporting instead of reporting stale numbers.

### Spans

gRPC server spans come from `otelgrpc` (health checks filtered out). Below them:

| Span                | Where                                        |
|---------------------|----------------------------------------------|
| `session.acquire`   | per-RPC session lookup incl. lock wait       |
| `pool.acquire`      | one-shot pool borrow (anonymous requests)    |
| `statement.execute` | DuckDB execution of an ad-hoc statement      |
| `statement.stream`  | delivery of result batches to the client     |
| `statement.update`  | DoPut update                                 |
| `statement.ingest`  | bulk ingestion                               |
| `schema.probe`      | GetSchema `LIMIT 0` probe                    |
| `prepared.create` / `prepared.execute` / `prepared.stream` / `prepared.update` | prepared statement lifecycle |
| `metadata.query`    | catalog/schema/table/keys endpoints (`flight.metadata_kind`) |
| `transaction.begin` / `transaction.end` | Flight transaction RPCs  |

`statement.execute` ends when DuckDB returns; `statement.stream` covers the
goroutine that feeds batches to the client, which is where most of the wall
clock of a large result goes.

**Attributes, not spans, for facts about a call.** `db.connection.source`
(transaction/session/pool) records which rung of `acquireConn`'s precedence
served the request — the first thing to check when a client reports a missing
temp table. `auth.method` and `session.source` (jwt/cookie/none) record how the
session id was derived. `db.connection.dirty` says whether the statement will
force the connection to be recycled. Deliberately absent: the authenticated
subject — a username or OIDC `sub` is a user identifier and spans go to the
collector. SQL text (`db.statement`) is DEBUG-gated for the same reason logs
are (see `statementAttr` in [internal/server/logging.go](internal/server/logging.go)):
statements carry credentials in `CREATE SECRET`/`ATTACH` and PII in literals.

**Events, not spans, for instants.** `pool.exhausted` (the caller had to wait
for a connection), `session.reclaimed_idle` (a live session lost its connection
to pool pressure), `result.limit_exceeded` (`MAX_RESULT_BYTES` tripped, with
bytes/rows already sent), `txn.control.skipped` (a redundant BEGIN/COMMIT was
no-oped), `transaction.attached_to_existing`, `stream.canceled`.

None of the unbounded identifiers — session id, statement handle, transaction
id — are ever used as metric attributes; they live on spans only.

## Configuration

All via environment variables. See README.md for the full table. Key ones:

- `LISTEN_ADDR` (default `0.0.0.0:31337`) — gRPC server
- `METRIC_ADDR` (default `0.0.0.0:9090`) — Prometheus metrics
- `MEMORY_LIMIT`, `MAX_THREADS`, `QUERY_TIMEOUT`, `POOL_SIZE` — DuckDB tuning
- `ICEBERG_*` — Iceberg REST Catalog connection (optional)
- `S3_*` — S3 storage credentials (optional, for when catalog doesn't vend
  credentials)
- `AUTH_TOKENS` — comma-separated bearer tokens. With no auth backend at all
  the server refuses to start; `AUTH_DISABLED=true` is the only way to run
  open, and the read-only header still works there (`auth.anonymousMiddleware`)
- A static token (`AUTH_TOKENS`, `AUTH_READONLY_TOKENS`) estimated below
  128 bits (`auth.EstimatedBits`) logs a WARN at startup naming the variable
  and the entry's position, never the token. A warning, not a refusal, so
  running deployments keep booting. With `AUTH_USERS`, an `AUTH_JWT_SECRET`
  below 32 bytes is refused (`minJWTSecretLen`) and one below 128 bits warns,
  since a handshake token lets anyone test HS256 guesses offline. Without
  `AUTH_USERS` it keys only session cookies, whose forgery selects among the
  forger's own sessions, so it is neither refused nor warned about
- `OIDC_ISSUER` needs `OIDC_AUDIENCE`; `S3_ENDPOINT` is TLS unless
  `S3_USE_SSL=false` or an `http://` scheme says otherwise (`config.ParseS3Endpoint`)
- `RATE_LIMIT_RPS`, `RATE_LIMIT_BURST` — per authenticated principal (default
  100/s, burst 1000); `RATE_LIMIT_AUTH_FAILURE_RPS`, `_BURST` — failed
  password logins per client and user name (default 1/s, burst 30),
  `RATE_LIMIT_TRUSTED_PROXIES` — whose `x-forwarded-for` counts. An rps of 0
  turns a limit off (README "Rate limiting")
- `LOG_LEVEL` — slog level (DEBUG, INFO, WARN, ERROR)
- `UNRESTRICTED_ENGINE`, `ALLOWED_DIRECTORIES`, `LOAD_EXTENSIONS` — the main
  instance's lockdown (README "Security"); every credential setting also
  takes `<NAME>_FILE`. An allowlist (`ALLOWED_DIRECTORIES`,
  `READ_ONLY_ALLOWED_DIRECTORIES`) that is unset is empty: the instance reaches
  the catalog and nothing else, so the lake's data files are refused, and
  `logAllowlists` (`cmd/server/allowlist.go`) WARNs at startup. An entry
  that still holds `$(NAME)` is dropped with its own WARN (`allowlistFromEnv`):
  Kubernetes leaves the reference as it is when the variable is undefined, as
  with the chart's optional read-only bucket Secret missing, and the entry then
  allows no real bucket. Before 0.6.3
  unset meant `s3://`, every bucket the key reaches: forgetting the setting
  must not be the open choice
- `RECONCILE_SQL_PATH` — operator-managed SQL file (typically a mounted
  Secret), executed instance-wide at startup and re-executed on content
  change (`internal/engine/reconcile.go`). It runs after the lockdown: only
  what the locked instance accepts (secrets, ATTACH inside the allowlist). DuckDB temporary secrets and
  loaded extensions are instance-wide, so rotation reaches every pooled
  connection without a restart. Errors report a label, never the SQL text.
- `REJECT_CLIENT_EXTENSIONS` — refuse a client-issued `INSTALL`/`LOAD`/`UPDATE
  EXTENSIONS`, alone or anywhere in a multi-statement script (split by
  `internal/sqlguard` before any of the script runs), and in a GetSchema probe
- `TEMP_DIRECTORY` — DuckDB spill directory; without it an in-memory engine
  errors on larger-than-memory operations (the read-only instance uses
  `<TEMP_DIRECTORY>/read-only`)
- `AUTH_READONLY_TOKENS`, `AUTH_READONLY_USERS`, `READ_ONLY_SESSIONS`,
  `READ_ONLY_POOL_SIZE`, `READ_ONLY_MEMORY_LIMIT`,
  `READ_ONLY_ALLOWED_DIRECTORIES`, `READ_ONLY_ICEBERG_CLIENT_ID`/`_SECRET`
  (the read-only instance's own catalog client) — read-only sessions (README "Read-only
  sessions" and "Security")

## Testing Patterns

- **server_test.go** — Uses native `flightsql.Client` against in-process server
- **adbc_test.go** — Uses ADBC driver + `database/sql` for compatibility testing
- **metering_test.go** — Unit tests for meteredReader
- **engine_test.go** — Engine init and pool tests
- **middleware_test.go** — Auth token validation
- **ratelimit/ratelimit_test.go** — bucket, refund, known-credential and bounds logic on a fake clock
- **ratelimit/server_test.go** — both limits through the real auth middleware over gRPC (flood from one address, as behind a proxy)
- **iceberg_integration_test.go** — Full Docker stack via testcontainers (
  `duckdb_arrow`)
- **sqlalchemy_integration_test.go** — Spins up a Python container running
  pytest against the in-process server. Exercises the gizmosql SQLAlchemy
  dialect and raw `adbc_driver_flightsql`. Build tag: `sqlalchemy_integration`.
  Python test sources live under `test/python/` and are embedded into the test
  binary.
- **jdbc_integration_test.go** — part of the same suite and build tag: runs
  `test/java/JdbcParameters.java` with the real Arrow JDBC driver in a Java
  container, away from UTC. The driver's version and checksum are pinned in
  `jdbc_driver_test.go`. The test downloads the jar on the host into
  `$DUCKFLIGHT_TEST_CACHE` (default: `duckflight-test` in the user cache
  directory), checks it, and copies it into the container. CI caches that
  directory keyed on `jdbc_driver_test.go` and saves it even when the job
  fails. Once master has saved it, runs reach Maven Central only when the pin
  changes (a cache saved on a PR branch serves that PR only). A download has
  a two-minute limit per attempt and retries on timeouts, 429 and server
  errors.

- **images_test.go** — every container image the tests start (Lakekeeper at
  the version workspace-gitops runs, PostgreSQL, Silo, Python, Temurin),
  pinned by digest with the tag kept for readers. Dependabot does not see
  them; move a pin by hand by resolving the new tag with
  `docker buildx imagetools inspect`. `docker-compose.yml` runs the same
  Lakekeeper version; Dependabot bumps the compose file's other images (by
  tag) but is told to leave its Lakekeeper alone, so that one moves by hand
  with this file.

- **lake_stack_test.go** — `startLakeStack`: Lakekeeper + PostgreSQL + Silo
  (MinIO) in containers, shared by the Iceberg suite and the SQLAlchemy suite.
  Silo counts as started only once `mcli alias set` accepts the root
  credentials: its liveness endpoint answers before the server has
  initialized, and a client in between gets "Server not initialized yet".
  The SQLAlchemy suite runs a second, lake-attached DuckFlight for
  `test/python/test_ingest.py` (ADBC `adbc_ingest`), reached through
  `DUCKFLIGHT_LAKE_PORT`.

Test helper: `server.SeedSQL(ctx, sql)` executes setup SQL on the global
engine, which is the server created last.

**Bare BEGIN/COMMIT/ROLLBACK** sent as SQL strings (e.g. by the gizmosql
SQLAlchemy dialect's `do_begin`/`do_commit`/`do_rollback`) are handled
natively by DuckDB: all RPCs for a session land on the same pinned
connection, so `ROLLBACK` after `BEGIN` works without any server-side
classification. The Flight RPC path
(`BeginTransaction`/`EndTransaction`) is independent — it gets its own txn
handle and binds to the session conn when one exists.

## Deployment

- **Dockerfile**: multi-stage (golang:1.27-trixie builder, debian:trixie-slim
  runtime). The server is built with `duckdb_use_static_lib` and
  `internal/duckdblink/link.sh`, and the build fails if `nm` finds TPC symbols
- **Third-party notices**: the Docker build collects the Go modules' license
  texts itself, for the tags the image builds with (`imageBuildTags`). DuckDB's
  and the extensions' are committed in
  `internal/notices/native.txt`. A DuckDB bump fails
  `TestNativeNoticesMatchDuckDB` until the pins in `internal/notices/native.go`
  are updated and the file is regenerated with
  `go run ./internal/notices native > native.txt && mv native.txt internal/notices/`
- **docker-compose.yml**: full local stack (PostgreSQL, MinIO, Lakekeeper,
  DuckFlight)
- **helm/duckflight/**: Helm chart with Deployment, Service, HPA, GRPCRoute,
  BackendTrafficPolicy
- **CI**: `.github/workflows/ci.yml` (lint + test), `release.yml` (Docker to
  GHCR), `release-helm.yml`
- **Releasing**: image tag `v<x.y.z>`, chart tag `helm/v<a.b.c>`, on the same
  commit. Bump `helm/duckflight/Chart.yaml` first, in the PR: `version` to the
  chart release, `appVersion` to the image release. Both release workflows
  check it and publish nothing on a mismatch: `release.yml` that `appVersion`
  is its tag, `release-helm.yml` that `version` is its tag and that the tag
  `v<appVersion>` is on the same commit. The chart is published as committed;
  until 0.0.22 the workflow rewrote both fields from the chart tag, so
  appVersion said the chart's version, not the image's. Push both tags at once:
  `git push origin v0.6.4 helm/v0.0.23`. From 0.0.23 the chart's default
  `image.tag` is its `appVersion` (values `image.tag: ""`), so `release-helm.yml`
  also waits, up to an hour, for `ghcr.io/fairtier/duckflight:<appVersion>` to
  exist and publishes nothing otherwise; re-run it once the image is there

## Reference implementation:

- https://github.com/gizmodata/gizmosql
- https://github.com/voltrondata/sqlflite
- https://github.com/apache/arrow-go/tree/main/arrow/flight/flightsql/example
