# DuckFlight

A Flight SQL server backed by [DuckDB](https://duckdb.org/) with native [Apache Iceberg](https://iceberg.apache.org/) support. Any standard Flight SQL client (ADBC, JDBC, Python, Go) can connect and query data stored in Iceberg tables — no custom SDKs required.

## How it works

DuckFlight embeds DuckDB as an in-memory compute engine and attaches to an Iceberg REST Catalog. After attaching, all Iceberg tables are queryable with standard SQL. DuckDB handles query execution and streams results back as Arrow record batches over the Flight SQL protocol.

```
Flight SQL Client (ADBC/JDBC/Python/Go)
        │
        │ gRPC
        ▼
   DuckFlight Server
        │
     DuckDB (in-memory)
        │
     ATTACH iceberg
        │
        ▼
  Iceberg REST Catalog ──► Object Storage (S3/GCS/MinIO)
```

### Key properties

- **One deployment per tenant** — no multi-tenant multiplexing; isolation comes from deployment isolation
- **Stateless compute** — DuckDB is ephemeral; all durable state lives in Iceberg
- **Horizontally scalable** — scale replicas behind a load balancer with session stickiness via auth header hashing; per-client sessions survive L7 proxies via a server-minted session cookie (`arrow_flight_session_id`)
- **Full Flight SQL protocol** — queries, prepared statements, transactions, catalog metadata

## Getting started

### Prerequisites

- Go 1.27+ with CGO enabled (`gcc` must be available)
- Docker and Docker Compose (for local development with Iceberg)

### Build

```bash
export CGO_LDFLAGS="$(internal/duckdblink/link.sh "$HOME/.cache/duckflight-link")"
go build -tags="duckdb_arrow duckdb_use_static_lib" -o duckflight ./cmd/server
```

The `duckdb_arrow` build tag is required to enable the Arrow interface in go-duckdb.
`duckdb_use_static_lib` with the flags `link.sh` prints links DuckDB's official
libraries without its `tpch` and `tpcds` extensions, whose data generators are
licensed under the TPC's terms rather than an open source license. The image and
CI build this way. `go build -tags=duckdb_arrow` alone also works (Linux and
macOS), but links both extensions; `link.sh` supports Linux only.

### Docker build

```bash
docker build -t duckflight .
```

The Docker image pre-downloads DuckDB extensions at build time into `/extensions` (JSON, Parquet and ICU are already built into the `duckdb-go` binary). No extension downloads happen at runtime — the image works in air-gapped environments. The DuckDB version is derived automatically from the `duckdb-go-bindings` module pinned in `go.mod`.

The extension set is build-arg configurable without forking the Dockerfile:

```bash
# core repo (extensions.duckdb.org) and community repo (community-extensions.duckdb.org)
docker build \
  --build-arg CORE_EXTENSIONS="iceberg avro httpfs" \
  --build-arg COMMUNITY_EXTENSIONS="gsheets" \
  -t duckflight-custom .

# extensions-only image, meant to run as an initContainer that copies
# /extensions into an emptyDir mounted over the server's EXTENSION_DIR
# (see helm values `extensions.image`). Build it from the same git ref as
# the server image — extension files are tied to the DuckDB version.
docker build --target extensions \
  --build-arg COMMUNITY_EXTENSIONS="gsheets" \
  -t duckdb-extensions .
```

### Run locally with Iceberg

The included `docker-compose.yml` starts a full local stack: PostgreSQL, MinIO (S3-compatible storage), [Lakekeeper](https://github.com/lakekeeper/lakekeeper) (Iceberg REST Catalog), and DuckFlight.

```bash
docker compose up
```

Once running, the Flight SQL server is available at `localhost:31337` and Prometheus metrics at `localhost:9090/metrics`.

### Run standalone (no Iceberg)

```bash
LISTEN_ADDR=0.0.0.0:31337 ./duckflight
```

Without Iceberg configuration, the server starts with a plain in-memory DuckDB — useful for testing the Flight SQL protocol. It is locked down like any other (see [Security](#security)): to query local files, list their directory in `ALLOWED_DIRECTORIES`.

## Configuration

All configuration is via environment variables. Each credential —
`AUTH_TOKENS`, `AUTH_READONLY_TOKENS`, `AUTH_USERS`, `AUTH_JWT_SECRET`,
`ICEBERG_CLIENT_ID`, `ICEBERG_CLIENT_SECRET`, `READ_ONLY_ICEBERG_CLIENT_ID`,
`READ_ONLY_ICEBERG_CLIENT_SECRET`, `S3_ACCESS_KEY`, `S3_SECRET_KEY` —
can instead be given as `<NAME>_FILE`, the path of a file holding it (a
mounted Kubernetes or Docker secret; one trailing newline is dropped; a missing
file reads as unset for the `AUTH_*` settings and refuses startup for the
others; setting both forms refuses startup, an empty variable counting as
unset). Prefer the file: what
is in a process's environment at start stays readable in `/proc/self/environ`
for its whole life, whatever the process unsets. The server removes the
variables and every `AWS_*` variable from its environment before DuckDB starts
(DuckDB copies `AWS_*` into settings any client can read), and the Helm chart
passes only files.

| Variable                | Default         | Description                                                                                                            |
|-------------------------|-----------------|------------------------------------------------------------------------------------------------------------------------|
| `LISTEN_ADDR`           | `0.0.0.0:31337` | gRPC listen address                                                                                                    |
| `METRIC_ADDR`           | `0.0.0.0:9090`  | Prometheus metrics address                                                                                             |
| `MEMORY_LIMIT`          | `1GB`           | DuckDB memory limit: a size, or a percentage of the container's memory limit (`60%`). The process needs more than this, so leave the container well above it. A percentage covers both instances when read-only sessions are on |
| `MAX_THREADS`           | `4`             | DuckDB thread count                                                                                                    |
| `QUERY_TIMEOUT`         | `30s`           | DuckDB statement timeout                                                                                               |
| `POOL_SIZE`             | `8`             | Arrow connection pool size                                                                                             |
| `MAX_RESULT_BYTES`      | `0`             | Max bytes per query result, counting nested/dictionary data (0 = unlimited). Exceeding it fails the stream with `ResourceExhausted` |
| `AUTH_TOKENS`           |                 | Comma-separated opaque bearer tokens (long-lived API keys)                                                             |
| `AUTH_USERS`            |                 | Comma-separated `user:password` pairs for the Flight Handshake basic-auth flow                                         |
| `AUTH_JWT_SECRET`       |                 | HMAC secret signing handshake-issued JWTs (with `AUTH_USERS`; min 32 bytes there) and keying session cookies; auto-generated if unset |
| `AUTH_JWT_TTL`          | `1h`            | Lifetime of handshake-issued JWTs                                                                                      |
| `OIDC_ISSUER`           |                 | OIDC issuer URL; enables JWT validation against its JWKS                                                               |
| `OIDC_AUDIENCE`         |                 | Required with `OIDC_ISSUER`: the JWT `aud` claim must contain this value. Without it any token the issuer minted for another client would be accepted, so the server refuses to start |
| `AUTH_DISABLED`         | `false`         | `true`/`1` to run **without authentication**: every network peer runs any SQL. Without it the server refuses to start unless `AUTH_TOKENS`, `AUTH_USERS`, `AUTH_READONLY_TOKENS` or `OIDC_ISSUER` gives it a credential to check. Exclusive with all of them |
| `RATE_LIMIT_RPS`        | `100`           | Requests per second **per authenticated principal**, checked after authentication (0 = off). See [Rate limiting](#rate-limiting) |
| `RATE_LIMIT_BURST`      | `1000`          | Burst of the per-principal limit (0 = the RPS value)                                                                   |
| `RATE_LIMIT_AUTH_FAILURE_RPS`   | `1`     | Failed password logins (Handshake) per second **per client address and user name**, checked before the password is (0 = off) |
| `RATE_LIMIT_AUTH_FAILURE_BURST` | `30`    | Burst of the failed-login limit (0 = the RPS value)                                                                    |
| `RATE_LIMIT_TRUSTED_PROXIES`    |         | Comma-separated CIDRs/addresses of reverse proxies; a login from one counts by the right-most `x-forwarded-for` address that is not one |
| `TLS_CERT`              |                 | Path to TLS certificate file (PEM). Must be set together with `TLS_KEY`                                                |
| `TLS_KEY`               |                 | Path to TLS private key file (PEM). Must be set together with `TLS_CERT`                                               |
| `TLS_CA`                |                 | Path to CA cert for client verification (mTLS)                                                                         |
| `ICEBERG_ENDPOINT`      |                 | Iceberg REST Catalog URL                                                                                               |
| `ICEBERG_WAREHOUSE`     |                 | Warehouse name to ATTACH                                                                                               |
| `ICEBERG_CLIENT_ID`     |                 | OAuth2 client ID for catalog auth                                                                                      |
| `ICEBERG_CLIENT_SECRET` |                 | OAuth2 client secret                                                                                                   |
| `ICEBERG_OAUTH2_URI`    |                 | OAuth2 token endpoint                                                                                                  |
| `S3_ENDPOINT`           |                 | S3-compatible storage endpoint, `host[:port]`; `http://host:port` or `https://host:port` names the scheme             |
| `S3_USE_SSL`            | `true`          | `false`/`0` for plain HTTP to a bare `S3_ENDPOINT`. TLS unless asked otherwise; disagreeing with the endpoint's scheme refuses startup |
| `S3_ACCESS_KEY`         |                 | S3 access key                                                                                                          |
| `S3_SECRET_KEY`         |                 | S3 secret key                                                                                                          |
| `S3_REGION`             |                 | S3 region                                                                                                              |
| `S3_URL_STYLE`          |                 | `path` for MinIO, `vhost` for AWS                                                                                      |
| `EXTENSION_DIR`         | `/extensions` (image) | DuckDB `extension_directory` holding pre-installed extensions                                                    |
| `RECONCILE_SQL_PATH`    |                 | Path to a SQL file executed instance-wide at startup and re-executed whenever its content changes (~10s poll). Meant for operator-managed `CREATE OR REPLACE SECRET` statements delivered as a mounted Secret; rotation reaches every pooled connection with no restart. It runs after the lockdown, so `LOAD`, `SET` and `ATTACH` outside `ALLOWED_DIRECTORIES` fail there (unless `UNRESTRICTED_ENGINE`). Missing file = nothing to do; a failing file is logged (label only, never the SQL text) and does not stop the server |
| `REJECT_CLIENT_EXTENSIONS` | `false`      | `true`/`1` to refuse a client-issued `INSTALL`/`LOAD`/`UPDATE EXTENSIONS` (`PermissionDenied`), alone or anywhere in a multi-statement script — the script is split with DuckDB's parser and refused before any of it runs. The locked-down engine refuses them anyway; this gives the clearer error. Provision extensions via `EXTENSION_DIR` and `LOAD_EXTENSIONS` |
| `ALLOWED_DIRECTORIES`   | none            | Comma-separated path/URL prefixes the main instance may read **and write** once locked down (DuckDB `allowed_directories`). Must name the warehouse, e.g. `s3://warehouse/`. Local directories may be listed for a server that serves local files. Unset or empty = nothing but the catalog, so every read of a table's data files is refused, and a WARN at startup says so (before 0.6.3 unset meant `s3://`, every bucket the S3 key reaches). An entry holding `$(NAME)`, as Kubernetes passes an undefined variable, is dropped with a WARN. The Iceberg catalog endpoint is always added, and `ICEBERG_OAUTH2_URI` as an exact URL in `allowed_paths`. See [Security](#security) |
| `LOAD_EXTENSIONS`       |                 | Comma-separated extensions the main instance loads at boot, from `EXTENSION_DIR`, before its lockdown. Nothing can be installed, loaded or autoloaded afterwards. `iceberg`, `httpfs` and `avro` are loaded without being named when `ICEBERG_ENDPOINT` is set |
| `UNRESTRICTED_ENGINE`   | `false`         | `true`/`1` turns the main instance's lockdown off, as before 0.6: every read-write client can then read the server's credentials and any file or URL the process reaches, load extensions and `SET` anything. Only for a server whose every client is as trusted as its operator |
| `AUTH_READONLY_TOKENS`  |                 | Comma-separated bearer tokens whose every request is read-only (see [Read-only sessions](#read-only-sessions)). Setting it turns read-only sessions on. A token in both this and `AUTH_TOKENS` is read-only |
| `AUTH_READONLY_USERS`   |                 | Comma-separated usernames from `AUTH_USERS` whose handshake-issued tokens are read-only (decided per request, so it also applies to tokens already issued). An unknown name refuses startup. Setting it turns read-only sessions on |
| `READ_ONLY_SESSIONS`    | `false`         | `true`/`1` to start the read-only instance without any read-only credential, for callers that only self-restrict with the `x-duckflight-read-only` header |
| `READ_ONLY_ICEBERG_CLIENT_ID`, `READ_ONLY_ICEBERG_CLIENT_SECRET` | the main client | The read-only instance's own OAuth2 client for the catalog, with the same token endpoint (`ICEBERG_OAUTH2_URI`). Give it a principal the catalog lets read and nothing else, so that the catalog refuses the read-only instance's writes too, not only DuckDB. Both or neither, and not without `ICEBERG_ENDPOINT` (either refuses startup); ignored with a warning while read-only sessions are off. It limits the catalog only: with `S3_ENDPOINT` set the instance still reads storage with the main S3 key. Rotating it needs a restart once the instance is up; while it is failing to boot, each retry reads the `_FILE` form again, so a corrected Secret is picked up without one |
| `READ_ONLY_POOL_SIZE`   | `POOL_SIZE`     | Connection pool of the read-only instance                                                                              |
| `READ_ONLY_MEMORY_LIMIT`| `MEMORY_LIMIT`  | Buffer pool of the read-only instance. With sizes, it is separate from the main one: the process can use up to the sum of both. When `MEMORY_LIMIT` is a percentage, this is one too and is taken out of it (default: a quarter of it) |
| `READ_ONLY_ALLOWED_DIRECTORIES` | none | Comma-separated path/URL prefixes the read-only instance may open (DuckDB `allowed_directories`). Must name the warehouse, e.g. `s3://warehouse/`. Unset or empty = nothing but the catalog, with a WARN at startup (before 0.6.3 unset meant `s3://`). An entry holding `$(NAME)` is dropped with a WARN. The Iceberg catalog endpoint is always added, and `ICEBERG_OAUTH2_URI` (if set) as an exact URL in `allowed_paths` |
| `TEMP_DIRECTORY`        |                 | DuckDB `temp_directory`. Without it an in-memory engine errors on larger-than-memory operations instead of spilling to disk |
| `TEMP_DIRECTORY_MAX_MIB` |              | Most that queries may spill to `TEMP_DIRECTORY`, in MiB. A query that needs more fails and the server keeps running. Set it below the size of the volume. With read-only sessions on, that instance gets a quarter of it. Default: 90% of the free disk |
| `LOG_LEVEL`             | `INFO`          | Log level: DEBUG, INFO, WARN, ERROR. `DEBUG` also puts SQL text on logs and spans                                      |
| `OTEL_EXPORTER_OTLP_ENDPOINT` |           | OTLP collector (`host:port`, scheme optional). Enables trace and log export; empty = traces off, logs to stderr only    |
| `OTEL_EXPORTER_OTLP_INSECURE` | `false`   | `true`/`1` to talk to the collector without TLS                                                                        |
| `OTEL_SERVICE_NAME`     | `duckflight`    | `service.name` on exported telemetry                                                                                   |

## Connecting

Any Flight SQL client works. Example with the ADBC Go driver:

```go
db, _ := sql.Open("flightsql", "grpc://localhost:31337")
rows, _ := db.QueryContext(ctx, "SELECT * FROM lake.default.my_table LIMIT 10")
```

BI tools: JDBC ones (DBeaver, Metabase) under [Authentication](#authentication) and
[Parameters over JDBC](#parameters-over-jdbc); [Excel and Power BI](#excel-and-power-bi)
have a section of their own.

## Authentication

Three auth backends can be combined freely. With none configured the server
refuses to start, unless `AUTH_DISABLED=true` says that it should take no
credentials at all — so a missing Secret or an empty variable stops the server
instead of opening it to every peer.

Examples below use [databow](https://github.com/columnar-tech/databow), an ADBC CLI client.

**Opaque bearer tokens** (`AUTH_TOKENS`) — long-lived API keys for service-to-service:

```bash
databow --driver flightsql --uri grpc+tcp://localhost:31337 \
  --option "adbc.flight.sql.authorization_header=Bearer my_token" \
  --query "SELECT 1"
```

JDBC (Arrow Flight SQL driver, for tools such as DBeaver or Metabase) takes the
token as a connection property. Add `&useEncryption=false` for a server without
TLS:

```
jdbc:arrow-flight-sql://localhost:31337/?token=my_token
```

OIDC tokens and read-only tokens work the same way in both.

Static tokens (`AUTH_TOKENS`, `AUTH_READONLY_TOKENS`) must be long random
strings, because a bearer token is not throttled before it is checked (see
[Rate limiting](#rate-limiting)). Generate one with `openssl rand -hex 32`. At
startup the server logs a `WARN` for every static token whose estimated
strength is below 128 bits, naming the variable and the token's position
among its non-empty entries (`"variable":"AUTH_TOKENS","position":2,"of":3`),
never the token. It still starts: rotate the token. The estimate is
length × log2(alphabet), with an alphabet of 16 for a token of hex digits only
and otherwise the character classes present (lower case 26, upper case 26,
digits 10, anything else 33). So 32 hex characters or 24 of base64 pass, and
`my_token` or `Password123!` warn. It is what a random string of that shape
would hold, so no warning does not prove a token random: a long word passes.

Over JDBC, with any login, the driver (20.0.0) ignores `commit()` and
`rollback()`, so with autocommit off every statement still commits at once.

For `?` parameters, see [Parameters over JDBC](#parameters-over-jdbc).

**Local users via Flight Handshake** (`AUTH_USERS`) — username/password, server mints a short-lived JWT on Handshake:

```bash
AUTH_USERS="alice:secret123" AUTH_JWT_SECRET="$(openssl rand -hex 32)" ./duckflight
# ...
databow --driver flightsql --uri grpc+tcp://localhost:31337 \
  --username alice --password secret123 --query "SELECT 1"
```

With `AUTH_USERS` set, `AUTH_JWT_SECRET` must be at least 32 bytes, or the
server stops, and it must be set explicitly for multi-replica deployments so
any pod can verify any pod's tokens. A secret estimated below 128 bits, the
same estimate as for static tokens, also logs a `WARN` at startup without the
secret: anyone holding one token it signed can test guesses offline and without
limit, so 32 digits pass the length check and still warn. Use
`openssl rand -hex 32`.

The server refuses to start on a malformed value rather than falling back to a
default: a typo in `AUTH_USERS`, `RATE_LIMIT_RPS` or `MAX_RESULT_BYTES` would
otherwise silently disable authentication, rate limiting or the result cap.
`NaN` and `Inf` are refused as rates. It
logs one explicit line at startup saying which auth backends are active, or
`AUTH DISABLED` with `AUTH_DISABLED=true`.

A handshake-issued token is accepted only while its user is still in
`AUTH_USERS`: removing a user ends its tokens at once, not after `AUTH_JWT_TTL`.

If the catalog, its token endpoint or the OIDC issuer isn't up yet, the server
waits for it up to 10 minutes before it listens, and logs what it is waiting
for. Once they answer, wrong credentials still stop it at once.

`AUTH_JWT_SECRET` also keys the session cookies described next: set it for
multi-replica deployments so a cookie minted by one pod verifies on another.

### Rate limiting

Two limits, both on by default, both answered with `ResourceExhausted`. There is
no global limit: one bucket shared by everybody, in front of authentication,
lets a client without any credential spend it and lock every real user out, and
a BI tool's burst did the same to everyone else by accident.

- **Per principal, after authentication** (`RATE_LIMIT_RPS`, `RATE_LIMIT_BURST`,
  default 100 per second, burst 1000). A principal is a user of `AUTH_USERS`
  (Handshake logins and the tokens they issue together), an OIDC subject, or one
  static token. The burst is sized for Excel or Power BI over ODBC, which send a
  metadata call per table and three RPCs per query, hundreds within a second or
  two of a refresh. All the clients that share one credential share its
  budget: give a service that fans many users out over one token a rate to
  match, or 0. With `AUTH_DISABLED` every request is one principal, so this is
  a global limit there.
- **Failed password logins, per client address and user name**
  (`RATE_LIMIT_AUTH_FAILURE_RPS`, `RATE_LIMIT_AUTH_FAILURE_BURST`, default 1 per
  second, burst 30). A Handshake with `Basic` credentials takes a token from
  its bucket before the password is checked and gives it back when the password
  is right, so only wrong passwords spend it. Once a bucket is out, its logins
  are refused unchecked, a right password included, since anything else would
  tell a guesser which guess was right. Names that are not in `AUTH_USERS`
  share one name per address, which keeps the table bounded; once a guesser
  has spent it, an unknown name answers `ResourceExhausted` where a known one
  with budget left answers `Unauthenticated`, which tells user names apart.

The client address is the TCP peer (an IPv6 address by its /64). Behind a
reverse proxy that is the proxy's, for every client, and then one client
guessing a user's password locks that user's logins out for everyone until it
stops. `RATE_LIMIT_TRUSTED_PROXIES` (comma-separated CIDRs or addresses) names
the proxies: a request from one of them counts by the right-most
`x-forwarded-for` address that is not one, which is the one the outermost
trusted proxy saw. Entries left of it are whatever the client sent and are never
used. List only the proxies' own addresses, and only proxies that append to
the header (Traefik and Envoy do): a listed address is believed about whom it
forwards for, so trusting a whole pod network lets any pod in it pick its own
key, or a victim's. The proxy must also see the real client address: on k3s,
Traefik behind its service load balancer sees it only with
`externalTrafficPolicy: Local`.

Bearer tokens are not limited before they are checked. They can't be guessed
(static tokens are compared whole, JWTs are signed with `AUTH_JWT_SECRET` or the
IdP's key), so refusing them unchecked would throttle no brute force and only
let a flood of junk refuse real users. Rejecting junk costs a header parse, a
hash and at most one signature check, and keyfunc refreshes the JWKS for an
unknown key id at most once in 5 minutes. `AUTH_TOKENS` values must therefore
be long random strings. The principal table holds at most 10,000 entries and
the failed-login table 100,000; idle ones are dropped, and keys that do not fit
share one bucket.

Health RPCs are exempt from both limits, as from authentication: shedding a
probe turns a load spike into a restart loop. `flightsql_ratelimit_rejected_total`
counts refusals by `limit` (`principal`, `auth_failure`).

### Sessions: when a client needs cookies

A session is one DuckDB connection of the client's own. It keeps temporary
tables, `USE`, `SET VARIABLE` (and `SET` and `ATTACH`, on an [unrestricted](#security) server)
and a SQL `BEGIN` from one statement to the next. The server
knows a client by its login (`AUTH_USERS`: user and password) or, with a token
(`AUTH_TOKENS`, OIDC), by the session cookie `arrow_flight_session_id` that it
sends with its first answer. It never goes by the network address.

A client that uses a token and does not return the cookie has no session. Every
call then runs on a clean connection:

| Without a session | |
|---|---|
| Queries, prepared statements, parameters, bulk ingest, cancel | work |
| Flight SQL transactions (ADBC with autocommit off) | work, including temporary tables and settings inside them |
| Several statements in one script | share one connection |
| Temporary tables, `USE`, variables between statements | are gone with the next statement |
| `BEGIN` as a statement of its own | is refused, because nothing would be left to commit |
| ADBC bulk ingest with autocommit off | commits at once: the driver does not say which transaction it belongs to |

Turn cookies on if you need any of the last three:

- **ADBC** (all languages): `adbc.flight.sql.rpc.with_cookie_middleware=true` as
  a database option; it is off by default. In Python:
  `dbapi.connect(uri, db_kwargs={"adbc.flight.sql.rpc.with_cookie_middleware": "true", ...})`
- **JDBC** (Arrow Flight SQL driver): on by default (`retainCookies=true`)
- **arrow-go**: pass `flight.NewClientCookieMiddleware()` when creating the client

The first call has no cookie yet, so a setting made by it is lost; a transaction
begun by it is not. `CloseSession` ends the session, and the cookie then names a
new one.

A session ends after 10 idle minutes. It ends earlier when every connection is
taken and another client needs one: at any time if it is idle without an open
transaction, and after one idle minute if it has one. The transaction is then
rolled back, and the client's next call in it says so. ADBC with autocommit off
always has a transaction open, so close connections you no longer use. A call
that finds every connection held by such clients waits up to 30 seconds and then
fails with a message that says why.

Since DuckDB 2.0, a statement that fails invalidates an open explicit
transaction, whatever the error: a misspelled table or column, a failed cast, or
a syntax error such as `SELEC 1`. Later statements then fail with gRPC
`FAILED_PRECONDITION` until a `ROLLBACK`. A `COMMIT` of such a transaction rolls it back and returns `ABORTED`,
because nothing was committed, and the Flight transaction handles that were part
of it answer the same from then on.

**OIDC** (`OIDC_ISSUER`) — clients fetch JWTs directly from your IdP; the server validates against its JWKS. ADBC's FlightSQL driver handles the OAuth2 flow including refresh:

```bash
databow --driver flightsql --uri grpc+tls://duckflight.example.com:443 \
  --option "adbc.flight.sql.oauth.flow=client_credentials" \
  --option "adbc.flight.sql.oauth.token_uri=https://idp.example.com/oauth/token" \
  --option "adbc.flight.sql.oauth.client_id=…" \
  --option "adbc.flight.sql.oauth.client_secret=…" \
  --query "SELECT 1"
```

## Parameters over JDBC

Prepared statements take `?` parameters with the Arrow Flight SQL JDBC driver
19.0.0 or newer. What its error messages mean:

| Message | Fix |
|---|---|
| `parameter ordinal 1 out of range` | Update the driver to 19.0.0 or newer. DuckFlight recognizes it by its user agent, so a proxy that replaces that has the same effect |
| `Binding value of type INTEGER is not yet supported for expected Arrow type Decimal(10, 2, 128)`, also with `LONG`, `DOUBLE` or `STRING` | Use a [form for decimals](#decimals) |
| `BigDecimal scale must equal that in the Arrow vector: 1 != 2` | `setBigDecimal(1, x.setScale(2))`. If that throws because it would round, use the text form for [decimals](#decimals) |
| `BigDecimal precision cannot be greater than that in the Arrow vector: 11 > 10` | The number has more digits than the column can hold. To compare with it, use the text form for [decimals](#decimals) |
| `Binding value of type NUMBER is not yet supported for expected Arrow type Utf8`, also with `INTEGER`, `LONG` or `DOUBLE` | DuckDB can't tell the parameter's type. Next to a `DECIMAL`, use a [form for decimals](#decimals); elsewhere `setString`, or a cast as in the last row below |

The driver accepts only the Java type that fits the parameter's SQL type:

| Parameter | Bind it with |
|---|---|
| Integers | any number without a fraction |
| `DECIMAL` | `setBigDecimal` with exactly the scale of the column; for anything else, see [Decimals](#decimals) |
| `FLOAT`, `DOUBLE` | any number |
| `TIMESTAMP` | `setTimestamp`; not `setDate` |
| `TIMESTAMPTZ` | `setString` with an offset: `2024-07-01T12:00:00+02:00`. `setTimestamp` is refused, because the driver sends the local time without its zone |
| `UUID`, `INTERVAL`, `ENUM`, lists and other nested types | `setString` |
| Calculations such as `balance + ?` | a cast to the column's type; for a `DECIMAL`, a [form for decimals](#decimals) |
| A type that the SQL doesn't tell, as in `SELECT ?` or `? IS NULL`, and often the parameters after it in the same condition | `setString`, or write `CAST(? AS INTEGER)` and use `setInt`. Cast to exactly the type that the parameter is compared with |

Use one connection per thread. In the driver, two threads that share one can get
each other's rows.

### Decimals

Where the Java code can't call `setBigDecimal` with the column's scale, put one
of these in the SQL instead of the `?`:

| Form | Bind it with |
|---|---|
| Whole numbers: `(CAST(? AS BIGINT) + 0)` | `setInt`, `setLong` |
| Text: `CAST(CAST(? AS VARCHAR) AS DECIMAL(38,9))`, where `DECIMAL(38,9)` is **your column's type**, or one with more decimals | `setString(1, x.toPlainString())` for a `BigDecimal`, `setString(1, BigDecimal.valueOf(x).toPlainString())` for a `double` |

```sql
SELECT * FROM orders WHERE price > (CAST(? AS BIGINT) + 0);
UPDATE orders SET price = COALESCE(price, (CAST(? AS BIGINT) + 0));
```

Some shorter ways fail, or give a wrong result without an error:

- **A cast to fewer decimals than the column has:** `COALESCE(amount, CAST(… AS
  DECIMAL(38,9)))` cuts a `DECIMAL(38,18)` column to 9 decimals.
- **`setString` without the cast:** in `(? IS NULL OR price = ?)`, DuckDB rounds the
  text to the column's type first, so `12.501` finds 12.50. If the value can have
  more decimals than the column, cast to a type that has them too. In
  `balance + ?`, DuckDB computes in `DOUBLE`.
- **A number with an exponent, such as `toString()` instead of `toPlainString()`
  writes:** DuckDB doesn't round all of them exactly. `9.99999999949E-1` becomes
  1.000000000 instead of 0.999999999.
- **`CAST(? AS DOUBLE)`:** a `DOUBLE` holds about 15 digits and turns the whole
  expression into `DOUBLE`. A comparison can match other long decimals, and an
  `UPDATE` with `COALESCE(amount, CAST(? AS DOUBLE))` changes `amount` itself.

With a type that has no room for more digits, such as a full `DECIMAL(38,0)` or a
`DECIMAL(38,38)`, some forms fail, always with an error. A division with `/` always
gives a `DOUBLE` in DuckDB.

### Values the driver changes before they reach the server

DuckFlight can't see any of these, so it can't refuse them:

| In Java | What arrives | Safe form |
|---|---|---|
| A fraction on an integer parameter: `setDouble(1, 1.7)` | `1` | `CAST(CAST(? AS VARCHAR) AS DECIMAL(38,9))` and `setString` |
| `NaN` on an integer parameter | `0` | check `Double.isNaN(x)` first |
| A whole number that doesn't fit a Java `long`, on an integer parameter: `setBigDecimal` with 2<sup>64</sup> + 5 on a `HUGEINT` | `5` | `CAST(CAST(? AS VARCHAR) AS HUGEINT)` and `setString` |
| `setObject(1, 7, Types.INTEGER, 0)`, the one with a scale, for any type; also a parameter that was never set | `NULL` | `setObject(1, 7, Types.INTEGER)` or `setObject(1, 7)` |
| Anything below a millisecond in `setTimestamp` | cut off | `CAST(CAST(? AS VARCHAR) AS TIMESTAMP)` and `setString` |

A `UBIGINT` parameter refuses negative numbers, and with them the numbers from
2<sup>63</sup> on, which the driver sends as negative ones. For those, write
`CAST(CAST(? AS VARCHAR) AS UBIGINT)` and use `setString`.

## Excel and Power BI

Both run on Windows only. There are two ways in:

| | Driver | Excel | Power BI Desktop |
|---|---|---|---|
| ODBC | [Apache Arrow Flight SQL ODBC Driver](https://github.com/apache/arrow/releases/tag/apache-arrow-26.0.1) 26.0.1, `Apache-Arrow-Flight-SQL-ODBC-26.0.1-win64.msi`, 64-bit only | Data > Get Data > From Other Sources > From ODBC | Get Data > ODBC, Import only |
| ADBC | The ADBC Flight SQL driver that Power BI Desktop ships, through a custom connector built from Microsoft's [DuckDB FlightSQL sample](https://github.com/microsoft/DataConnectors/tree/master/samples/DuckDbFlightSQL) | no | Import and DirectQuery |

Both send a password or token, so serve them over TLS: DuckFlight's own
(`TLS_CERT`/`TLS_KEY`) or a proxy in front of it that speaks HTTP/2 to it. Connect with a read-only
login ([Read-only sessions](#read-only-sessions)): a report never needs to write.

Tested on Linux with the same drivers against a DuckFlight with an Iceberg catalog,
not in Excel or Power BI themselves.

### ODBC (Excel, and Power BI in Import mode)

After installing the MSI, from Get Data > ODBC:

- **Data source name**: (None)
- **Advanced options > Connection string**:
  `driver={Apache Arrow Flight SQL ODBC Driver};host=duckflight.example.com;port=443;useEncryption=true`.
  Add `trustedCerts=C:\path\to\ca.pem` for a certificate that Windows doesn't trust. The
  driver's other options are in Arrow's
  [connection-options.md](https://github.com/apache/arrow/blob/apache-arrow-26.0.1/cpp/src/arrow/flight/sql/odbc/connection-options.md).
- **Credentials**: Database, with the user and password of `AUTH_USERS`. For a token,
  Default or Custom with `token=…` as the credential property, so that it doesn't end
  up in the connection string saved with the workbook.

The navigator lists the catalogs (`lake` and DuckDB's own `memory`, `system`, `temp`),
then schemas and tables, with column types. Queries are sent as SQL with
`"lake"."schema"."table"`.

Tested with driver 26.0.1 built from source, unixODBC 2.3.12 and pyodbc 5.5.0: connect
with user and password or a token, with and without TLS; list catalogs, schemas, tables
and columns (DECIMAL with its precision and scale), the type list; queries with
`ORDER BY`, `GROUP BY` and `LIMIT`; 10,000 rows; UTF-8 text including emoji; strings of
5,000 characters; `BIGINT`, `INTEGER`, `DOUBLE`, `BOOLEAN`, `DATE`, `TIMESTAMP`,
`DECIMAL(18,2)`, `DECIMAL(38,9)`, `UUID`, `BLOB`, lists and structs.

Limits, all in the driver:

| | |
|---|---|
| Parameters (`?`) | Not supported by the driver: it has no `SQLBindParameter` or `SQLNumParams` |
| Statements other than queries | Run only queries (`SELECT`, `WITH`, `FROM`, `SHOW`, `DESCRIBE`). The driver reads a statement's columns before running it, and crashes the application when there are none: DDL, `INSERT`, `PRAGMA`, and SQL of several statements. Excel and Power BI send only queries of their own; this is about SQL typed into "SQL statement" |
| Keys | `SQLPrimaryKeys` and `SQLForeignKeys` aren't implemented, so no relationships are detected |
| `DECIMAL` | Always described as 19 digits wide, with the right scale. As text, a value below 10<sup>-6</sup> in a column with more than 6 decimals comes as `0E-9` or `1.00E-7`, which pyodbc can't parse |
| `TIMESTAMPTZ` | Arrives as the UTC time, without a zone |
| `TIME` | Wrong: 13:45:30.123456 arrives as 00:00:49.530123 (microseconds read as nanoseconds). Cast to `VARCHAR` |
| `INTERVAL` | Refused ("Invalid conversion") |
| Lists, structs | Arrive as JSON text |
| Autocommit off | Refused; the driver has no transactions |

### ADBC custom connector (Power BI, also DirectQuery)

Power BI Desktop ships the ADBC Flight SQL driver (`libadbc_driver_flightsql.dll`);
a connector built on `Adbc.Connection` uses it. Microsoft's
[DuckDB FlightSQL sample](https://github.com/microsoft/DataConnectors/tree/master/samples/DuckDbFlightSQL)
is such a connector, written for a DuckDB behind Flight SQL, and works with DuckFlight
unchanged:

1. Build it into a `.mez` with the Power Query SDK, and copy that to
   `Documents\Power BI Desktop\Custom Connectors`.
2. In Power BI Desktop, File > Options and settings > Options > Security > Data
   Extensions: allow extensions to load without validation (it isn't signed), and restart.
3. Get Data > DuckDb (FlightSQL). **Server** `duckflight.example.com:443` (the port is
   needed: the connector assumes 32010), **Encryption** Enabled, **Database** `lake`
   (or empty to see every catalog). Credentials: Username & Password, or API Key /
   Bearer Token with the token.

The connector browses with SQL (`SHOW DATABASES`, `information_schema`), not with Flight
SQL's metadata calls, and folds Power Query steps into DuckDB SQL; tables are named
`"schema"."table"`, which resolves in `lake` because every connection `USE`s
`lake.default`. `TestIceberg_PowerBINavigation` sends its navigation SQL.

Tested with the ADBC Flight SQL driver at the commit Power Query SDK tools 2.160.2 ship
(arrow-adbc `86667c4d`, between ADBC 24 and 25, arrow-go 18.8.0): the 206 distinct
statements of the sample's own recorded test run, on a read-only login, with and
without TLS. 170 return exactly what DuckDB returns for the same SQL on the same tables.
Of the other 36, two name a view and a `HUGEINT` column the test tables don't have, and
33 fail the same way in DuckDB itself, so they are the sample's SQL, not DuckFlight's;
the last is a NUL character:

| Power Query step | Generated SQL that DuckDB refuses |
|---|---|
| Start or end of a day, month, quarter, year, hour | `day`, `month`, … as bare column names |
| Rounding to digits (Sin, Cos, Log, Sqrt, … rounded; Ceiling) | `floor(x, n)`, `ceil(x, n)` |
| Date or DateTime to a number | `CAST(date AS INTEGER)` |
| DateTime arithmetic, durations | `timestampdiff`, `interval 1 Nanosecond` |
| A literal with a NUL character in it | cut at the NUL before DuckDB sees it |

Do such steps in a dbt model or after loading. Other limits: refreshing in the Power BI
service needs an on-premises data gateway with the connector installed, and the sample
is Microsoft's reference code, published as Beta.

## Bulk ingest

ADBC's `adbc_ingest` (Flight SQL `CommandStatementIngest`) writes Arrow data
into a table: in the Iceberg catalog, which is the default, or in DuckDB's own
`memory` database.

Use it, not `executemany` over a prepared `INSERT`, for anything large: one
call binds at most 100,000 parameter rows or 16 MiB of Arrow data
(`ResourceExhausted` beyond that), because bound rows are held in memory until
the statement is closed.

```python
with conn.cursor() as cur:
    cur.adbc_ingest("orders", table, mode="create_append")  # lake."default".orders
    cur.adbc_ingest("orders", table, mode="append", catalog_name="lake", db_schema_name="sales")
```

- A new table gets the types DuckDB gives the Arrow columns, the same as
  `CREATE TABLE … AS` over the data would. A stream with no rows still
  creates it. DuckDB reads no Arrow half floats (`float16`).
- `mode="replace"` drops the table and creates it again. `mode="create"`
  appends to a table that already exists instead of failing.
- The rows are written about every 102,400 rows or 64 MiB (counted as the
  values DuckDB holds, so a dictionary column counts in full), whichever
  comes first, and once at the end, so a large ingest into an Iceberg table makes
  one commit for each of those, not one per Arrow batch. A problem with the
  target, such as a missing table or a wrong number of columns, is reported
  at the first write, not at the first batch. In autocommit, rows written
  before an error stay. Inside a transaction a rollback takes them all back;
  without a session, ingest with autocommit off commits at once (see the
  table above).

## Read-only sessions

A caller can be limited to reading. The credential decides — the client cannot
opt out:

- **`AUTH_READONLY_TOKENS`** — bearer tokens that are always read-only.
- **`AUTH_READONLY_USERS`** — `AUTH_USERS` names whose handshake tokens are read-only.
- **`x-duckflight-read-only: true`** (or `1`) — a request header with which a
  caller holding a read-write credential restricts *itself*, e.g. one service
  that runs both trusted queries and queries written by an AI agent. The header
  only ever takes privileges away; `false`/`0`/absent leave the credential's
  mode, any other value is refused (`InvalidArgument`) rather than guessed at.
  OIDC tokens have no read-only mapping yet; use the header. With
  `AUTH_DISABLED` the header is the only way to a read-only session, and it
  works there too: such a request is served read-only, or refused
  (`FailedPrecondition`) when read-only sessions are off.

```bash
AUTH_TOKENS="$RW_TOKEN" AUTH_READONLY_TOKENS="$AGENT_TOKEN" ./duckflight
databow --driver flightsql --uri grpc+tcp://localhost:31337 \
  --option "adbc.flight.sql.authorization_header=Bearer $AGENT_TOKEN" \
  --query "SELECT count(*) FROM lake.default.orders"
```

A read-only request:

1. is served by a **second DuckDB instance** with its own pool, sessions and
   memory limit. It boots like the main one (extensions, secrets, the Iceberg
   catalog — attached `READ_ONLY`, signed in with `READ_ONLY_ICEBERG_CLIENT_ID`
   if set, else the main client) and then, before serving anything, sets
   `allowed_directories` (`READ_ONLY_ALLOWED_DIRECTORIES`), `allowed_paths`
   (the OAuth2 token URL, if set), `enable_external_access = false` and `lock_configuration = true`. These
   settings are instance-wide and one-way in DuckDB, which is why it is a
   separate instance rather than a pool on the main one;
2. has every statement checked by **DuckDB's own parser** before it reaches
   that instance (`internal/sqlguard`, on a third, empty, isolated DuckDB
   instance): only what parses as a SELECT is allowed — `SELECT`, `WITH … SELECT`,
   `FROM tbl`, `VALUES`, `DESCRIBE`, `SHOW`, `SUMMARIZE`, plain `EXPLAIN` —
   and only **one statement** as DuckDB's parser splits the text the engine
   will run, so a script is refused whole, even one of SELECTs; `EXPLAIN` must
   come first (no comment before it) and be followed by whitespace; table functions by allowlist (generators,
   `duckdb_*` catalog functions, `iceberg_snapshots`/`iceberg_metadata`), no
   `read_*`/`glob`/`query()`/`duckdb_secrets()`/`getenv`/`FROM 'path'` scans,
   and no qualified name DuckDB would join into a file name: `FROM data.csv`
   is schema `data`, table `csv` to the parser, and reads `./data.csv` when no
   such table binds. Such a name is looked up on the read-only instance itself
   (`SELECT 1 FROM "data"."csv" LIMIT 0` on a connection of its own, the same
   catalogs and `USE` as the statement's) and allowed when it names a table or
   view, so a lake table `raw.json` reads as a table; one that names nothing is
   refused. When that lookup fails, the name is looked for among the catalog's
   views (`duckdb_views()`, which does not bind them) before the failure is
   taken as a miss, and a miss is told by DuckDB's error type (Catalog,
   Permission, extension autoload), not its text: a view whose body no longer
   binds (it reads a table dropped since) fails with the same `does not
   exist` a missing name does, and its caller gets that bind error, not a
   refusal. The lookup sees the catalog as it is now, not a read-only
   transaction's snapshot (a table created since still resolves; one dropped
   since falls through to the engine's file refusal). A lookup that fails or
   times out answers `UNAVAILABLE` (or the caller's own deadline), not a
   refusal. The list of types is in `internal/sqlguard/readonly.go`; only such
   names cost the lookup, once per distinct name.
   A refusal is `PermissionDenied` with a reason naming the construct; a syntax
   error is `InvalidArgument`;
3. cannot ingest (`DoPut` bulk ingestion is refused), cannot use a transaction a
   read-write request began, and gets `SqlInfoFlightSqlServerReadOnly = true`
   (and no DDL/ingestion support) from `GetSqlInfo`.

**If the read-only instance cannot boot** (its catalog client is refused, the
catalog is down, a credential is wrong), the server starts anyway and the main
instance serves. Read-only requests are answered `Unavailable` ("read-only
engine is not available yet", with the number of failed attempts; the cause
is in the server log, not in the answer), and the boot is retried in the
background, every 5 seconds at first and doubling up to every 5 minutes, until
it works: no restart is needed once the cause is gone (a grant made, the
catalog back; a corrected read-only client is read again on each retry when it
comes from `READ_ONLY_ICEBERG_CLIENT_*_FILE`). The first attempt is made before
the server listens, so a catalog that hangs rather than refuses delays the
start by DuckDB's HTTP timeout. Each failure is a WARN
log line; `duckflight_read_only_available` says whether the instance is up
(0/1), `duckflight_read_only_boot_failures_total` counts the failures, and the gRPC health service
`duckflight.ReadOnly` is `NOT_SERVING` until the instance has booted. The
server's own health status (the empty service name, which the chart's probes
ask) reflects the main instance only: it is `SERVING` once the server has
started, which needs the main instance to boot; a main instance that cannot
boot still stops the server.

A read-only request to a server without read-only sessions enabled is refused
(`FailedPrecondition`), never served read-write. With no read-only setting at
all, nothing changes: no second instance is started.

The read-only instance sees the Iceberg lake exactly like the main one (tables
and commits made after it started included). It does **not** see the main
instance's in-memory tables, temp tables or `SET` overrides. `RECONCILE_SQL_PATH`
is applied to both instances; on the read-only one, statements that need
external access after its lockdown (`INSTALL`/`LOAD`, a secret type whose
extension was not loaded at boot) fail and are logged.

## Security

**Threat model.** A holder of a read-write credential may change the lake: it
writes, alters and drops tables in the attached catalog, and nothing narrows
that per table. It may **not** have the server's own reach. Since 0.6 the main
instance is locked down once booted, like the read-only one (below), unless
`UNRESTRICTED_ENGINE` is set. Before 0.6 every read-write client could read
`/proc/self/environ` (the catalog's client secret, the S3 key, the server's own
tokens), `COPY … TO` any bucket the key reached, load extensions and reach the
network. Every credential the server held while such clients had access should
be treated as read by them, and rotated when one of them leaves.

**The main instance's lockdown.** After booting (extensions, the server's
secrets, the catalog attached), the main instance sets `allowed_directories`
(`ALLOWED_DIRECTORIES`: the warehouse, plus the catalog endpoint; unset, only
the catalog), `allowed_paths`
(the OAuth2 token URL), `enable_external_access = false` and
`lock_configuration = true`, all instance-wide and one-way. Verified against
Lakekeeper + S3 in `test/iceberg_locked_test.go` and on a bare instance in
`internal/engine/locked_test.go`, a read-write client then cannot:

- read any local file: `read_text('/proc/self/environ')`, `/proc/self/mem`,
  the mounted Secret files, `glob('/**')`, `read_csv('/etc/passwd')`;
- read or write outside `allowed_directories`: `COPY … TO` a local path,
  another bucket or a URL, `EXPORT DATABASE`, `read_parquet` of another bucket,
  `read_csv('http://…')`;
- `INSTALL`, `LOAD` or autoload an extension;
- `ATTACH` or `DETACH` anything. The engine alone refuses a local file, an
  object outside the warehouse and another catalog endpoint, but not another
  warehouse of the same catalog, and an `ATTACH … (TYPE iceberg)` that names no
  secret uses the server's own; attachments are also instance-wide, so a
  `DETACH lake` and a new `ATTACH … AS lake` would change the lake for every
  client. The server therefore refuses any statement other than
  `SELECT`/`INSERT`/`UPDATE`/`DELETE`/transaction control that contains the
  word `ATTACH` or `DETACH`, like the secret statements below (so
  `CREATE TABLE t AS SELECT 'attach' AS x` is refused too; `INSERT` and
  `SELECT` that contain the word are not);
- change any setting: `SET`/`RESET`/`PRAGMA` and the table functions that set
  things (`enable_profiling()`, `enable_logging()`), so neither
  `allowed_directories`, nor `temp_directory`, nor `http_proxy` (which would send
  the server's catalog and storage requests through a host of the client's
  choosing);
- create, replace or drop a secret. DuckDB allows that under the lockdown, and
  an `http` secret's `HTTP_PROXY` scoped to the catalog or bucket redirects the
  server's own requests just as `SET http_proxy` would, so the server refuses
  any statement other than `SELECT`/`INSERT`/`UPDATE`/`DELETE`/transaction
  control that contains the word `SECRET` (`PermissionDenied`). That is a
  keyword match, not a parse, and errs on refusing: `CREATE TABLE secret (…)`
  is refused too;
- see a secret in clear: `duckdb_secrets()` is redacted, `redact := false`
  refused, and `current_setting('s3_secret_access_key')` is empty because no
  `AWS_*` variable is left for DuckDB to copy.

Persistent secrets (`~/.duckdb/stored_secrets`) are off on every instance,
`UNRESTRICTED_ENGINE` included: none is loaded at startup, so a secret file
planted in the server's home directory has no effect, and `CREATE PERSISTENT
SECRET` fails. The secret manager is started during boot, after which DuckDB
refuses `SET allow_persistent_secrets` and `SET secret_directory`, so an
unrestricted client cannot turn persistence back on either
(`internal/engine/persistent_secrets_test.go`).

What still works: reads and writes of the lake through the catalog (`CREATE
TABLE`, `INSERT`, `UPDATE`, `DELETE`, `CREATE TABLE … AS`, `DROP`, schemas,
transactions, `iceberg_snapshots`), temp and in-memory tables (`memory.main`),
`USE`, `SET VARIABLE`, bulk ingest, spilling to `TEMP_DIRECTORY`.

What a client loses, on purpose: `SET` of anything, `TimeZone` included (the
server's settings apply), `ATTACH`/`DETACH`, extensions other than the loaded ones, local files and
URLs outside `ALLOWED_DIRECTORIES`, `duckdb_extensions()` (it lists the
extension directory, which is not allowed). A server that needs any of that
for clients it trusts like itself sets `UNRESTRICTED_ENGINE`.

**Residual, on both instances:** inside `allowed_directories` DuckDB permits
raw reads and writes of objects, so a read-write client can `COPY … TO` or
`read_parquet` any key of the warehouse bucket, around the catalog. It can
change the lake through the catalog anyway; narrow `ALLOWED_DIRECTORIES` to the
warehouse bucket so that this is all it reaches.

A read-only credential is meant for a caller that may also not *change* the
lake — an AI agent, an ad-hoc explore UI. The boundary is two independent layers: the parser check
above, and the engine confinement below it, which holds on its own if the
parser check ever misses something. Verified against Lakekeeper + S3 in
`test/iceberg_integration_test.go`, the read-only *instance itself* (with the
parser check bypassed) refuses: writes to the lake (`READ_ONLY` attach); local
files and `http(s)://` URLs; any S3 path outside `allowed_directories`;
`INSTALL`/`LOAD`; any `SET`/`RESET`/`PRAGMA` of a setting
(`lock_configuration`); and unredacted secrets (`duckdb_secrets()` is redacted,
`redact := false` is refused).

**What a read-only caller can still do:**

- Read every table in the attached lake, and the catalog metadata. There is no
  per-table authorization. Without `READ_ONLY_ICEBERG_CLIENT_ID` the instance
  signs in to the catalog as the main instance does, so the catalog lets it
  write wherever the main one may: then only the `READ_ONLY` attach and the
  parser check keep it from writing. With its own reader client, the catalog
  refuses its writes as well.
- Consume resources: queries are bounded by `QUERY_TIMEOUT`,
  `READ_ONLY_MEMORY_LIMIT`, `MAX_RESULT_BYTES` and the rate limiter, not by
  anything read-only specific.
- Within `allowed_directories`, DuckDB itself permits raw reads *and writes*
  of objects. The parser check is what stops `read_parquet('s3://…')`,
  `FROM 's3://…'` and `COPY … TO` there; with `s3://` listed that is every
  bucket the S3 credential reaches. Keep `READ_ONLY_ALLOWED_DIRECTORIES` to
  the warehouse bucket to shrink what a parser-check gap could expose.
- Call any scalar function not on the short denylist. The table-function
  allowlist and the scalar denylist in `internal/sqlguard/readonly.go` are the
  place to review on every DuckDB upgrade: a new function that touches files,
  the network or state is admitted by the denylist until it is named there
  (the engine confinement still applies to it).

**Known gaps.** The Iceberg catalog endpoint is always in
`allowed_directories` (since DuckDB 2.0.1 its HTTP requests are checked there
too), which is why Iceberg keeps working. That admits more than the catalog API:
`iceberg_metadata` and `iceberg_snapshots` take a path as well as a table, so a
read-only caller can make the instance send requests to any URL under the
endpoint, without the catalog's token. With no path in `ICEBERG_ENDPOINT` that
is the whole host, e.g. Lakekeeper's `/management` API; give the endpoint its
path (`…/catalog`) and keep management endpoints from answering anonymous
requests. An explicit `ICEBERG_OAUTH2_URI` is admitted as that one URL
(`allowed_paths`): DuckDB appends `/` to every `allowed_directories` entry, which
would refuse the token URL itself and fail every lake query from the first token
refresh on. `TestReadOnlyTokenRefreshAfterLockdown` fetches a token after the
lockdown; a real expiry against an OAuth2-authenticated catalog is not exercised
(Lakekeeper runs without auth in the integration tests).
The DuckDB-specific `PIVOT t ON … USING …` *statement* is refused (the parser
check cannot serialize it); the SQL-standard `FROM t PIVOT (… FOR … IN …)`
and `UNPIVOT` work.
Each instance can read and list its own `temp_directory`, which DuckDB admits
implicitly under the lockdown, and the main instance's contains the read-only
one's (`<TEMP_DIRECTORY>/read-only`): a read-write client can `read_csv`,
`glob` and `COPY … TO` there, and a read-only one could read its own if the
parser check missed a path. What lies there is the spill of the workspace's
own queries (DuckDB's block files, nothing of the server's), but a `COPY … TO`
into it is not counted by `TEMP_DIRECTORY_MAX_MIB`, so a read-write client
can fill the volume. `TestLockedEnginesRefuseDottedFileNames` pins that
each instance reads a file in its own temp directory.
Settings tried and rejected: `disabled_filesystems = 'LocalFileSystem'` is
global and breaks spilling to `temp_directory`; `enable_external_access =
false` at open time (DSN) prevents loading the Iceberg extensions at all.

## Observability

DuckFlight is instrumented with OpenTelemetry end to end.

**Metrics** are always on, in Prometheus format at `METRIC_ADDR` (`:9090/metrics`
by default). Beyond query counts, durations and bytes there are per-result size
and row counters, transaction and prepared-statement gauges, and the numbers
that explain saturation: pool idle/capacity, how long acquiring a connection
took, how many connections were recycled, how many could not be replaced yet, and how many sessions were
created or evicted (and why — `closed`, `reaped`, `reclaimed`, `shutdown`),
and, with read-only sessions on, whether the read-only engine is up
(`duckflight_read_only_available`) and how often it failed to boot.

**Traces and logs** are exported when `OTEL_EXPORTER_OTLP_ENDPOINT` is set; logs
also always go to stderr. Spans cover the DuckDB execution and the result
streaming separately — for a large result most of the time a client waits is
delivery, after execution has already finished — plus session acquisition,
prepared statements, transactions and metadata endpoints. Spans carry the facts
you need to explain surprising behaviour: which connection a request was routed
to (`db.connection.source`: transaction, session or pool), how the session id
was derived (`auth.method`, `session.source`), rows and bytes delivered, and
events for pool exhaustion, idle-session reclamation and result-size cutoffs.

SQL text is attached to logs and spans only at `LOG_LEVEL=DEBUG`: statements
routinely carry credentials (`CREATE SECRET`, `ATTACH … (TOKEN …)`) and PII in
literals. Authenticated usernames and OIDC subjects are never put on spans.

## Kubernetes deployment

A Helm chart is included at `helm/duckflight/`:

```bash
helm install my-tenant helm/duckflight/ \
  --set iceberg.endpoint=https://catalog.example.com/v1 \
  --set iceberg.warehouse=my_warehouse \
  --set 'engine.allowedDirectories={s3://my-bucket/}' \
  --set 'readOnly.allowedDirectories={s3://my-bucket/}'
```

The allowlists are required for the lake: without `engine.allowedDirectories`
(or `engine.warehouseBucketSecret`) the server reaches the catalog but refuses
every table's data files, and says so in a WARN at startup.

The image defaults to `ghcr.io/fairtier/duckflight:<appVersion>`, the image released from the chart's own commit; set `image.tag` to run another.

The chart includes: Deployment, Service, HPA, Gateway API GRPCRoute, and Envoy Gateway BackendTrafficPolicy for consistent-hash routing on the `authorization` header.

For [read-only sessions](#read-only-sessions) the chart can take two values from Secrets that exist only in the cluster:

- `auth.readOnlyTokensSecret` (`name`, `key`): the read-only tokens, when they live apart from `auth.existingSecret`. Without the Secret the server starts with read-only sessions off.
- `readOnly.icebergSecret`: a Secret with `client-id` and `client-secret`, the read-only instance's own catalog client (`READ_ONLY_ICEBERG_CLIENT_ID`/`_SECRET`, as files). The pod waits for it.
- `readOnly.warehouseBucketSecret` (`name`, `key`): the name of the warehouse bucket. The chart adds `s3://<bucket>/` to `READ_ONLY_ALLOWED_DIRECTORIES`. Without the Secret, read-only queries on the lake are refused; read-write callers are not affected. Kubernetes then passes the entry as `s3://$(READ_ONLY_WAREHOUSE_BUCKET)/`, which the server drops with a WARN, followed by the WARN for an empty allowlist.

`engine.warehouseBucketSecret` does the same for the main instance's `ALLOWED_DIRECTORIES`; there the pod waits for the Secret, since the main instance would serve nothing without it. `engine.allowedDirectories`, `engine.loadExtensions` and `engine.unrestricted` set the other [lockdown](#security) values.

The chart mounts every credential Secret (`auth.existingSecret`, `auth.readOnlyTokensSecret`, `iceberg.existingSecret`, `s3.existingSecret`) as files under `/etc/duckflight/secrets/` and passes their paths as `<NAME>_FILE`, never the values as environment variables. Up to chart 0.0.18 they were environment variables, which every read-write client of an unrestricted engine could read in `/proc/self/environ`.

## Upgrading from DuckDB 1.5: partition-evolved tables

DuckFlight on DuckDB 2.0 can show rows again that a DuckDB 1.5.x `DELETE`
removed. This happens only on an Iceberg table whose partitioning was changed
(`ALTER TABLE … SET PARTITIONED BY`) before the `DELETE`, and only to rows in
data files written under the earlier partitioning. DuckDB 1.5.x recorded every
position delete under the partitioning current at the time of the `DELETE`.
Iceberg applies a position delete only to data files of its own partitioning,
which DuckDB 2.0 does, so those deletes stop applying. No error is raised: the
rows read as live. Tables that were never repartitioned are not affected.

**Run the checks before upgrading.** The rows come back the moment a reader on
DuckDB 2.0 serves the table. Run the checks with DuckDB 1.5 before moving a
deployment to 2.0, and repair as soon as it has moved. A writer still on DuckDB
1.5 that deletes rows (dbt models run through DuckDB 1.5, say) keeps creating affected deletes until it moves to 2.0 too, so check
again once the last one has.

Three scripts in [`scripts/`](scripts/) handle one table each. Set the table
name in the file (the repair script names it twice) and send the whole file as
one statement, with a read-write credential (read-only sessions refuse `SET
VARIABLE`, `query()` and the file readers). All three read the table's current
snapshot.

1. [`partition-specs-in-use.sql`](scripts/partition-specs-in-use.sql) is the
   cheap first filter. It reads only the manifest list. A table can be affected
   only if it uses more than one `partition_spec_id` and has a delete manifest
   (`check_further` is true). Runs on DuckDB 1.5 and 2.0.
2. [`detect-partition-evolved-deletes.sql`](scripts/detect-partition-evolved-deletes.sql)
   lists the rows that come back, one per stale delete record: the data file and
   the row's position in it, the delete file, and the two specs that don't
   match. Runs on DuckDB 1.5 and 2.0. On 2.0 it also shows `live_now` (the row
   is served again) and `row_values` (the row as served). On 1.5 the rows are
   still hidden, so `live_now` is false there and `row_values` empty. An empty
   result means the table is not affected.
3. [`repair-partition-evolved-deletes.sql`](scripts/repair-partition-evolved-deletes.sql)
   deletes exactly the listed rows, by data file and position, through DuckDB
   2.0. The new delete records are filed under the data file's own
   partitioning, and readers on DuckDB 1.5 and 2.0 then agree. A row written
   after the original `DELETE` is in another data file and cannot match.
   Running the script again deletes nothing, and on DuckDB 1.5 it deletes
   nothing at all. Afterwards the detect script still lists the rows, because
   the stale 1.5 records stay in the table, but with `live_now` false.

Re-running the original `DELETE` statement instead is correct only if its
predicate still matches exactly the rows the detect script lists, and nothing
written since. On a live table that is rarely certain, and when dbt or dlt
generated the `DELETE`, the predicate is usually not known. Use the repair
script.

Limits:

- **Credentials vended by the catalog are untested.** The scripts read the
  manifest list and delete files with `read_avro` and `read_parquet`, which were
  checked against a static S3 key (`S3_*`). Whether the catalog's vended
  credentials reach those paths has not been checked.
- **Other readers can still disagree.** After the repair, pyiceberg 0.12.0
  still returned rows that DuckDB 1.5 had deleted in our test, including rows
  whose delete was filed under the right partitioning, which the scripts don't
  list. Check every reader of the table, not only DuckDB.

A related case, without a repair: on a table whose partitioning was removed
entirely (`ALTER TABLE … RESET PARTITIONED BY`) and that then got more rows,
a DuckDB 1.5.6 `DELETE` fails with `Can't change source type (STRUCT(…)) to
target type ("NULL")`. After that, neither 1.5.6 nor 2.0.1 could read the table
in our test, which did not check whether reads already failed before the
`DELETE`. Don't remove the partitioning of a table that DuckDB writes to.

## Testing

```bash
# The link the image ships, as under Build
export CGO_LDFLAGS="$(internal/duckdblink/link.sh "$HOME/.cache/duckflight-link")"

# Unit and protocol conformance tests
go test -tags="duckdb_arrow duckdb_use_static_lib" ./internal/...

# Iceberg integration tests (requires Docker)
go test -tags="duckdb_arrow duckdb_use_static_lib" ./test/...

# SQLAlchemy + ADBC and JDBC client tests (requires Docker)
go test -tags="duckdb_arrow duckdb_use_static_lib sqlalchemy_integration" ./test/...
```

## Project structure

```
cmd/server/          Entry point, env config, graceful shutdown
internal/
  auth/              gRPC bearer token middleware, read-only credentials
  config/            Config struct and defaults
  duckdblink/        Links DuckDB without the tpch and tpcds extensions (link.sh, loader)
  engine/            DuckDB lifecycle, Arrow connection pool, bulk ingest, hardened read-only instance
  sqlguard/          Parser-based statement policy on an isolated DuckDB instance
  server/
    server.go          FlightSQL server core, SqlInfo registration
    statements.go      Query execution, DML, bulk ingest
    prepared.go        Prepared statements
    parameters.go      Parameter types described to clients (JDBC)
    transactions.go    BEGIN/COMMIT/ROLLBACK
    readonly.go        Read-only plane routing and statement policy
    readonly_boot.go   Read-only engine boot, retried in the background until it works
    metadata.go        Catalog/schema/table/table-type endpoints
    primarykeys.go     Primary key metadata
    foreignkeys.go     Imported/exported keys, cross-reference
    xdbctypeinfo.go    JDBC type info metadata
    metering.go        OpenTelemetry instruments, metered reader
    tracing.go         Span attribute keys and conventions
    logging.go         Structured Flight SQL + gRPC logging
  notices/           Generator for the image's third-party license texts
  otelutil/          Shared instrumentation scope and span helpers
  telemetry/         OpenTelemetry SDK setup (OTLP traces/logs, Prometheus metrics)
helm/duckflight/     Helm chart for Kubernetes deployment
test/                Iceberg integration tests (testcontainers)
scripts/             Upgrade checks to run by hand against a catalog
docs/                Design documents for planned features
```

## License

[Apache License 2.0](./LICENSE). [NOTICE](./NOTICE) names the code adapted from
other projects. The published image carries both in `/usr/share/doc/duckflight/`
and the license texts of the third-party code in it in `THIRD_PARTY_NOTICES`.
