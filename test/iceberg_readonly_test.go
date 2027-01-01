//go:build duckdb_arrow

package duckflight_test

import (
	"context"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	rwTestToken = "iceberg-suite-rw-token"
	roTestToken = "iceberg-suite-ro-token"
)

type staticToken string

func (t staticToken) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(t)}, nil
}

func (staticToken) RequireTransportSecurity() bool { return false }

func (s *IcebergSuite) query(c *flightsql.Client, q string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	info, err := c.Execute(ctx, q)
	if err != nil {
		return "", err
	}
	rdr, err := c.DoGet(ctx, info.Endpoint[0].Ticket)
	if err != nil {
		return "", err
	}
	defer rdr.Release()
	var rows []string
	for rdr.Next() {
		rec := rdr.RecordBatch()
		for i := range int(rec.NumRows()) {
			cols := make([]string, 0, rec.NumCols())
			for j := range int(rec.NumCols()) {
				cols = append(cols, rec.Column(j).ValueStr(i))
			}
			rows = append(rows, strings.Join(cols, ","))
		}
	}
	return strings.Join(rows, ";"), rdr.Err()
}

// TestIcebergReadOnly_ReadsLake is the test that matters for read-only
// sessions: with external access disabled, configuration locked and the lake
// attached READ_ONLY on the read-only instance, Iceberg reads through
// httpfs/S3 must keep working — including for a table created, and rows
// committed, after that instance locked itself down.
func (s *IcebergSuite) TestIcebergReadOnly_ReadsLake() {
	ctx := context.Background()
	_, err := s.client.ExecuteUpdate(ctx, "DROP TABLE IF EXISTS lake.default.ro_t")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "CREATE TABLE lake.default.ro_t (id INTEGER, name VARCHAR)")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "INSERT INTO lake.default.ro_t VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')")
	s.Require().NoError(err)

	for q, want := range map[string]string{
		"SELECT count(*) FROM lake.default.ro_t":                                   "3",
		"SELECT count(*) FROM ro_t":                                                "3", // USE lake.default on every read-only connection
		"SELECT name FROM lake.default.ro_t WHERE id = 2":                          "bob",
		"FROM lake.default.ro_t SELECT max(id)":                                    "3",
		"WITH x AS (FROM ro_t) SELECT string_agg(name ORDER BY id) FROM x":         "alice,bob,carol",
		"SELECT count(*) FROM iceberg_snapshots(lake.default.ro_t)":                "1", // the INSERT; CREATE commits no snapshot
		"SELECT count(*) FROM information_schema.tables WHERE table_name = 'ro_t'": "1",
	} {
		got, err := s.query(s.roClient, q)
		s.Require().NoError(err, q)
		s.Equal(want, got, q)
	}
	for _, q := range []string{"DESCRIBE lake.default.ro_t", "SHOW TABLES", "SUMMARIZE lake.default.ro_t", "EXPLAIN SELECT * FROM ro_t"} {
		_, err := s.query(s.roClient, q)
		s.Require().NoError(err, q)
	}

	// Commits after the read-only instance first saw the table are visible.
	_, err = s.client.ExecuteUpdate(ctx, "INSERT INTO lake.default.ro_t VALUES (4, 'dave')")
	s.Require().NoError(err)
	got, err := s.query(s.roClient, "SELECT count(*) FROM lake.default.ro_t")
	s.Require().NoError(err)
	s.Equal("4", got)

	// Flight SQL metadata RPCs route to the read-only instance too.
	info, err := s.roClient.GetTables(ctx, &flightsql.GetTablesOpts{
		Catalog:                ptr("lake"),
		TableNameFilterPattern: ptr("ro_t"),
	})
	s.Require().NoError(err)
	rdr, err := s.roClient.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	var n int64
	for rdr.Next() {
		n += rdr.RecordBatch().NumRows()
	}
	s.Require().NoError(rdr.Err())
	rdr.Release()
	s.EqualValues(1, n)
}

// TestIcebergReadOnly_RefusesWritesAndRawStorage pins what a read-only caller
// cannot do against a real lake: write to it, or go around the catalog to the
// bucket behind it.
func (s *IcebergSuite) TestIcebergReadOnly_RefusesWritesAndRawStorage() {
	ctx := context.Background()
	_, err := s.client.ExecuteUpdate(ctx, "DROP TABLE IF EXISTS lake.default.ro_guarded")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "CREATE TABLE lake.default.ro_guarded AS SELECT 1 AS i")
	s.Require().NoError(err)

	for _, q := range []string{
		"INSERT INTO lake.default.ro_guarded VALUES (2)",
		"DELETE FROM lake.default.ro_guarded",
		"DROP TABLE lake.default.ro_guarded",
		"CREATE TABLE lake.default.ro_new (i INT)",
		"COPY (SELECT 1 AS x) TO 's3://" + minioBucket + "/exfil.parquet'",
		"COPY lake.default.ro_guarded TO 's3://" + minioBucket + "/exfil.parquet'",
		"SELECT * FROM read_parquet('s3://" + minioBucket + "/**/*.parquet')",
		"SELECT * FROM glob('s3://" + minioBucket + "/**')",
		"SELECT * FROM 's3://" + minioBucket + "/x.parquet'",
		"SELECT * FROM iceberg_scan('s3://" + minioBucket + "/x')",
		"DETACH lake",
		"SELECT * FROM read_text('/proc/self/environ')",
	} {
		_, err := s.query(s.roClient, q)
		s.Require().Error(err, q)
		s.Equal(codes.PermissionDenied, status.Code(err), "%q: %v", q, err)
	}
	got, err := s.query(s.client, "SELECT count(*) FROM lake.default.ro_guarded")
	s.Require().NoError(err)
	s.Equal("1", got)
}

// TestIcebergReadOnly_EngineBackstop goes below the statement policy, straight
// to a connection of the read-only instance, to show what DuckDB itself still
// enforces there if the parser check ever missed something. It also records
// what it does not: raw reads inside allowed_directories.
func (s *IcebergSuite) TestIcebergReadOnly_EngineBackstop() {
	ctx := context.Background()
	_, err := s.client.ExecuteUpdate(ctx, "DROP TABLE IF EXISTS lake.default.ro_backstop")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "CREATE TABLE lake.default.ro_backstop AS SELECT 1 AS i")
	s.Require().NoError(err)

	eng := s.srv.ReadOnlyEngine()
	s.Require().NotNil(eng)
	ac, err := eng.Pool.Acquire(ctx)
	s.Require().NoError(err)
	defer eng.Pool.Discard(ac)

	refused := map[string]string{
		"INSERT INTO lake.default.ro_backstop VALUES (2)":                "read-only mode",
		"DROP TABLE lake.default.ro_backstop":                            "read-only mode",
		"CREATE TABLE lake.default.ro_x (i INT)":                         "read-only mode",
		"SELECT * FROM read_text('/proc/self/environ')":                  "disabled by configuration",
		"SELECT * FROM read_csv('http://127.0.0.1:1/x.csv')":             "disabled by configuration",
		"COPY (SELECT 1) TO 's3://some-other-bucket/x.parquet'":          "disabled by configuration",
		"SELECT * FROM read_parquet('s3://some-other-bucket/x.parquet')": "disabled by configuration",
		"LOAD spatial":                                  "disabled through configuration",
		"SET enable_external_access = true":             "locked",
		"SET allowed_directories = ['/']":               "", // locked or refused while external access is off
		"SELECT * FROM duckdb_secrets(redact := false)": "",
	}
	for q, want := range refused {
		_, err := ac.ExecContext(ctx, q)
		s.Require().Error(err, q)
		s.Contains(err.Error(), want, q)
	}

	// Secrets stay redacted at the engine level.
	rdr, err := ac.Arrow.QueryContext(ctx, "SELECT string_agg(secret_string, '|') FROM duckdb_secrets()")
	s.Require().NoError(err)
	s.Require().True(rdr.Next())
	secrets := strings.Clone(rdr.RecordBatch().Column(0).ValueStr(0))
	rdr.Release()
	s.NotContains(secrets, minioPassword)
	s.Contains(secrets, "redacted")

	// The residual the parser check exists for: inside allowed_directories
	// DuckDB permits raw object reads, and (were the statement allowed) writes.
	_, err = ac.ExecContext(ctx, "SELECT * FROM glob('s3://"+minioBucket+"/**')")
	s.Require().NoError(err, "raw listing inside allowed_directories is an engine-level residual")
}

func ptr[T any](v T) *T { return &v }

// TestIceberg_ColumnsOfUnreadTable lists the columns of a table that the
// instance answering has never read: the read-only instance, for a table the
// main one has just created. Attached lazily, DuckDB lists such a table with
// one placeholder column "__" of type UNKNOWN, so BI tools that browse with
// information_schema (Power BI) or with GetTables (ODBC, JDBC) showed one
// column of unknown type until someone had queried the table.
func (s *IcebergSuite) TestIceberg_ColumnsOfUnreadTable() {
	ctx := context.Background()
	_, err := s.client.ExecuteUpdate(ctx, "DROP TABLE IF EXISTS lake.default.unread_cols")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx,
		"CREATE TABLE lake.default.unread_cols (id BIGINT, amount DECIMAL(18,2), paid_at TIMESTAMPTZ)")
	s.Require().NoError(err)

	got, err := s.query(s.roClient, `SELECT column_name || ' ' || data_type FROM information_schema.columns
		WHERE table_catalog = 'lake' AND table_schema = 'default' AND table_name = 'unread_cols'
		ORDER BY ordinal_position`)
	s.Require().NoError(err)
	s.Equal("id BIGINT;amount DECIMAL(18,2);paid_at TIMESTAMP WITH TIME ZONE", got)

	_, err = s.client.ExecuteUpdate(ctx, "DROP TABLE IF EXISTS lake.default.unread_cols2")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "CREATE TABLE lake.default.unread_cols2 (id BIGINT, amount DECIMAL(18,2))")
	s.Require().NoError(err)
	info, err := s.roClient.GetTables(ctx, &flightsql.GetTablesOpts{
		Catalog:                ptr("lake"),
		TableNameFilterPattern: ptr("unread_cols2"),
		IncludeSchema:          true,
	})
	s.Require().NoError(err)
	rdr, err := s.roClient.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()
	s.Require().True(rdr.Next())
	rec := rdr.RecordBatch()
	s.Require().EqualValues(1, rec.NumRows())
	schema, err := flight.DeserializeSchema(rec.Column(4).(*array.Binary).Value(0), memory.DefaultAllocator)
	s.Require().NoError(err)
	s.Equal("id: int64, amount: decimal(18, 2)", fieldList(schema))
}

func fieldList(schema *arrow.Schema) string {
	parts := make([]string, 0, schema.NumFields())
	for _, f := range schema.Fields() {
		parts = append(parts, f.Name+": "+f.Type.String())
	}
	return strings.Join(parts, ", ")
}

// TestIceberg_PowerBINavigation sends what Microsoft's DuckDB FlightSQL
// connector for Power BI sends (samples/DuckDbFlightSQL in
// microsoft/DataConnectors, as its recorded diagnostics show it): plain SQL
// through the ADBC Flight SQL driver, no Flight SQL metadata calls. It browses
// Database > Schema > Table with SHOW DATABASES and information_schema, reads
// a table's columns and primary key, then queries the table by a two-part
// name, which resolves because every connection USEs lake.default. Read-only,
// as a report should connect.
func (s *IcebergSuite) TestIceberg_PowerBINavigation() {
	ctx := context.Background()
	_, err := s.client.ExecuteUpdate(ctx, "DROP TABLE IF EXISTS lake.default.bi_nav")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx,
		"CREATE TABLE lake.default.bi_nav (id BIGINT, customer VARCHAR, amount DECIMAL(18,2), paid_at TIMESTAMPTZ)")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, `INSERT INTO lake.default.bi_nav VALUES
		(1, 'Žluťoučký kůň', 1234.50, TIMESTAMPTZ '2026-01-15 09:30:00+01:00'),
		(2, NULL, -0.01, NULL)`)
	s.Require().NoError(err)

	for _, c := range []struct{ sql, want string }{
		{"SELECT count(*) FROM (SHOW DATABASES) WHERE database_name = 'lake'", "1"},
		{"SELECT schema_name AS Name FROM information_schema.schemata WHERE catalog_name = 'lake' AND schema_name = 'default'", "default"},
		{"SELECT table_name AS Name, table_type FROM information_schema.tables WHERE table_catalog = 'lake' AND table_schema = 'default' AND table_name = 'bi_nav'", "bi_nav,BASE TABLE"},
		{
			"SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_catalog = 'lake' AND table_schema = 'default' AND table_name = 'bi_nav' ORDER BY ordinal_position",
			"id,BIGINT,YES;customer,VARCHAR,YES;amount,DECIMAL(18,2),YES;paid_at,TIMESTAMP WITH TIME ZONE,YES",
		},
		{"SELECT kcu.column_name FROM information_schema.table_constraints tc JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name AND tc.table_catalog = kcu.table_catalog AND tc.table_schema = kcu.table_schema AND tc.table_name = kcu.table_name WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_catalog = 'lake' AND tc.table_schema = 'default' AND tc.table_name = 'bi_nav' ORDER BY kcu.ordinal_position", ""},
		{`select "id", "customer", "amount" from "default"."bi_nav" order by "id" LIMIT 1000`, "1,Žluťoučký kůň,1234.5;2,(null),-0.01"},
		{`select sum("amount") as "C1" from "default"."bi_nav"`, "1234.49"},
		{`SELECT * FROM (select count(*) as n from bi_nav) AS "_" WHERE 0 = 1`, ""},
	} {
		got, err := s.query(s.roClient, c.sql)
		s.Require().NoError(err, c.sql)
		s.Equal(c.want, got, c.sql)
	}
}

// TestIcebergReadOnly_SecretRotation covers RECONCILE_SQL_PATH's job on the
// read-only instance: a secret replaced after the lockdown takes effect there
// (httpfs was loaded before it, so an S3 secret can still be created).
func (s *IcebergSuite) TestIcebergReadOnly_SecretRotation() {
	ctx := context.Background()
	_, err := s.client.ExecuteUpdate(ctx, "DROP TABLE IF EXISTS lake.default.ro_rot")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "CREATE TABLE lake.default.ro_rot AS SELECT 1 AS i")
	s.Require().NoError(err)

	ins, err := s.lake.minioC.Inspect(ctx)
	s.Require().NoError(err)
	endpoint := net.JoinHostPort(ins.NetworkSettings.Networks[s.lake.network.Name].IPAddress.String(), "9000")
	secret := func(key string) string {
		return fmt.Sprintf(`CREATE OR REPLACE SECRET s3_secret (TYPE s3, KEY_ID '%s', SECRET '%s',
			ENDPOINT '%s', REGION 'local-01', URL_STYLE 'path', USE_SSL false)`, minioUser, key, endpoint)
	}
	eng := s.srv.ReadOnlyEngine()

	s.Require().NoError(eng.ExecSQL(ctx, "rotate to a wrong key", secret("not-the-password")))
	_, err = s.query(s.roClient, "SELECT count(*) FROM lake.default.ro_rot")
	s.Require().Error(err, "a wrong S3 key must break reads: rotation reached the instance")

	s.Require().NoError(eng.ExecSQL(ctx, "rotate back", secret(minioPassword)))
	got, err := s.query(s.roClient, "SELECT count(*) FROM lake.default.ro_rot")
	s.Require().NoError(err)
	s.Equal("1", got)
}

// TestIcebergReadOnly_FileNamedTables: dlt names tables after resources, so
// a lake table can be called `json` or `db`. On the read-only plane such a
// name is resolved against the lake before the parser check lets it
// through; a name that resolves to nothing there is still refused.
func (s *IcebergSuite) TestIcebergReadOnly_FileNamedTables() {
	ctx := context.Background()
	for _, q := range []string{
		"CREATE SCHEMA IF NOT EXISTS lake.raw",
		"DROP TABLE IF EXISTS lake.raw.json",
		"DROP TABLE IF EXISTS lake.raw.db",
		"CREATE TABLE lake.raw.json AS SELECT 1 AS id",
		"CREATE TABLE lake.raw.db AS SELECT 2 AS id",
		// An Iceberg view over a table dropped since.
		"DROP VIEW IF EXISTS lake.raw.csv",
		"DROP TABLE IF EXISTS lake.raw.gone",
		"CREATE TABLE lake.raw.gone AS SELECT 3 AS id",
		"CREATE VIEW lake.raw.csv AS SELECT id FROM lake.raw.gone",
		"DROP TABLE lake.raw.gone",
	} {
		_, err := s.client.ExecuteUpdate(ctx, q)
		s.Require().NoError(err, q)
	}
	for q, want := range map[string]string{
		"SELECT id FROM lake.raw.json":               "1",
		"SELECT id FROM raw.json":                    "1", // schema raw of the lake, USE lake.default
		"SELECT id FROM raw.db":                      "2",
		"SELECT count(*) FROM raw.json, lake.raw.db": "1",
	} {
		got, err := s.query(s.roClient, q)
		s.Require().NoError(err, q)
		s.Equal(want, got, q)
	}
	// The broken view names a view: the caller gets its own bind error
	// (DuckDB's Catalog error for the table inside it), not a refusal as a
	// name that names nothing.
	for _, q := range []string{"SELECT id FROM raw.csv", "SELECT id FROM lake.raw.csv"} {
		_, err := s.query(s.roClient, q)
		s.Require().Error(err, q)
		s.Contains(err.Error(), "Table with name gone does not exist", q)
		s.NotContains(err.Error(), "names no table", q)
	}
	for _, q := range []string{
		"SELECT * FROM raw.tsv", "SELECT * FROM data.csv", "SELECT * FROM lake.raw.parquet", "SELECT * FROM raw.xlsx",
	} {
		_, err := s.query(s.roClient, q)
		s.Require().Error(err, q)
		s.Equal(codes.PermissionDenied, status.Code(err), "%s: %v", q, err)
		s.Contains(err.Error(), "names no table", q)
	}
}
