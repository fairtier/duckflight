//go:build duckdb_arrow

package duckflight_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/fairtier/duckflight/internal/auth"
	"github.com/fairtier/duckflight/internal/config"
	duckserver "github.com/fairtier/duckflight/internal/server"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	minioUser     = "minio-root-user"
	minioPassword = "minio-root-password"
	minioBucket   = "warehouse"
	pgUser        = "postgres"
	pgPassword    = "postgres"
	pgDB          = "lakekeeper"
	warehouseName = "demo"
	poolSize      = 4
)

// ---------------------------------------------------------------------------
// Suite
// ---------------------------------------------------------------------------

type IcebergSuite struct {
	suite.Suite

	server flight.Server
	client *flightsql.Client
	srv    *duckserver.DuckFlightSQLServer
	// authServer serves the same DuckFlight server behind the auth
	// middleware, so the read-only credential can be exercised against the
	// lake. roClient presents the read-only token.
	authServer flight.Server
	roClient   *flightsql.Client
	mem        *memory.CheckedAllocator
	lake       *lakeStack
}

func (s *IcebergSuite) SetupSuite() {
	s.lake = startLakeStack(s.T())

	// 9. Boot DuckFlight server with Iceberg catalog attached.
	// S3 credentials are passed so DuckDB can read/write data files in MinIO.
	srv, err := duckserver.New(&config.Config{
		MemoryLimit:      "512MB",
		MaxThreads:       2,
		QueryTimeout:     "30s",
		PoolSize:         poolSize,
		IcebergEndpoint:  s.lake.catalogURL,
		IcebergWarehouse: warehouseName,
		// No OAuth2 — Lakekeeper runs without auth in tests
		S3Endpoint:   s.lake.s3Endpoint,
		S3DisableSSL: true, // MinIO in a container speaks plain HTTP
		S3AccessKey:  minioUser,
		S3SecretKey:  minioPassword,
		S3Region:     "local-01",
		S3URLStyle:   "path",
		// The main instance is locked down too (the default), confined to
		// the warehouse bucket.
		AllowedDirectories: []string{"s3://" + minioBucket + "/"},
		// Read-only sessions on, confined to the warehouse bucket — the
		// narrowed allowlist the README recommends over the s3:// default.
		ReadOnly: &config.ReadOnlyConfig{
			PoolSize:           2,
			AllowedDirectories: []string{"s3://" + minioBucket + "/"},
		},
	})
	s.Require().NoError(err)
	s.srv = srv

	s.server = flight.NewServerWithMiddleware(nil)
	s.server.RegisterFlightService(flightsql.NewFlightServer(srv))
	s.Require().NoError(s.server.Init("localhost:0"))
	go func() { _ = s.server.Serve() }()

	cl, err := flightsql.NewClient(
		s.server.Addr().String(),
		nil, nil,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	s.Require().NoError(err)
	s.client = cl

	authMW, err := auth.Middleware(auth.Config{
		StaticTokens:         []string{rwTestToken},
		ReadOnlyStaticTokens: []string{roTestToken},
	})
	s.Require().NoError(err)
	s.authServer = flight.NewServerWithMiddleware([]flight.ServerMiddleware{*authMW})
	s.authServer.RegisterFlightService(flightsql.NewFlightServer(srv))
	s.Require().NoError(s.authServer.Init("localhost:0"))
	go func() { _ = s.authServer.Serve() }()
	s.roClient, err = flightsql.NewClient(
		s.authServer.Addr().String(),
		nil, nil,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithPerRPCCredentials(staticToken(roTestToken)),
	)
	s.Require().NoError(err)
}

func (s *IcebergSuite) TearDownSuite() {
	if s.client != nil {
		_ = s.client.Close()
	}
	if s.roClient != nil {
		_ = s.roClient.Close()
	}
	if s.authServer != nil {
		s.authServer.Shutdown()
	}
	if s.server != nil {
		s.server.Shutdown()
	}
	if s.srv != nil {
		_ = s.srv.Close()
	}
	s.lake.terminate()
}

func (s *IcebergSuite) SetupTest() {
	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	s.client.Alloc = s.mem
}

func (s *IcebergSuite) TearDownTest() {
	s.mem.AssertSize(s.T(), 0)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func (s *IcebergSuite) execQuery(query string) []arrow.RecordBatch {
	ctx := context.Background()
	info, err := s.client.Execute(ctx, query)
	s.Require().NoError(err)

	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	var recs []arrow.RecordBatch
	for rdr.Next() {
		rec := rdr.RecordBatch()
		rec.Retain()
		recs = append(recs, rec)
	}
	s.Require().NoError(rdr.Err())
	return recs
}

func releaseRecs(recs []arrow.RecordBatch) {
	for i := range recs {
		recs[i].Release()
	}
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

func (s *IcebergSuite) TestIceberg_WriteAndReadBack() {
	ctx := context.Background()

	_, err := s.client.ExecuteUpdate(ctx,
		"CREATE TABLE test_rw (id INTEGER, name VARCHAR)")
	s.Require().NoError(err)

	result, err := s.client.ExecuteUpdate(ctx,
		"INSERT INTO test_rw VALUES (1, 'alice'), (2, 'bob')")
	s.Require().NoError(err)
	s.EqualValues(2, result)

	recs := s.execQuery("SELECT id, name FROM test_rw ORDER BY id")
	defer releaseRecs(recs)

	s.Require().NotEmpty(recs)
	var totalRows int64
	for _, rec := range recs {
		totalRows += rec.NumRows()
	}
	s.EqualValues(2, totalRows)

	rec := recs[0]
	s.Equal(int32(1), rec.Column(0).(*array.Int32).Value(0))
	s.Equal("alice", rec.Column(1).(*array.String).Value(0))
}

func (s *IcebergSuite) TestIceberg_TablesAppearInMetadata() {
	ctx := context.Background()

	_, err := s.client.ExecuteUpdate(ctx,
		"CREATE TABLE IF NOT EXISTS meta_test (x INTEGER)")
	s.Require().NoError(err)

	// GetCatalogs should include "lake"
	info, err := s.client.GetCatalogs(ctx)
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	var catalogs []string
	for rdr.Next() {
		col := rdr.RecordBatch().Column(0).(*array.String)
		for i := 0; i < col.Len(); i++ {
			catalogs = append(catalogs, col.Value(i))
		}
	}
	s.Contains(catalogs, "lake", "GetCatalogs should include 'lake'")

	// GetTables with catalog filter should show our Iceberg table
	info, err = s.client.GetTables(ctx, &flightsql.GetTablesOpts{
		Catalog:                new("lake"),
		TableNameFilterPattern: new("meta_test"),
	})
	s.Require().NoError(err)
	rdr2, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr2.Release()

	var tableCount int64
	for rdr2.Next() {
		tableCount += rdr2.RecordBatch().NumRows()
	}
	s.Greater(tableCount, int64(0), "meta_test table should appear in GetTables")
}

func (s *IcebergSuite) TestIceberg_TransactionCommit() {
	ctx := context.Background()

	_, err := s.client.ExecuteUpdate(ctx,
		"CREATE TABLE txn_commit (id INTEGER, val VARCHAR)")
	s.Require().NoError(err)

	tx, err := s.client.BeginTransaction(ctx)
	s.Require().NoError(err)

	_, err = tx.ExecuteUpdate(ctx,
		"INSERT INTO txn_commit VALUES (1, 'committed')")
	s.Require().NoError(err)

	s.Require().NoError(tx.Commit(ctx))

	recs := s.execQuery("SELECT * FROM txn_commit")
	defer releaseRecs(recs)

	var totalRows int64
	for _, rec := range recs {
		totalRows += rec.NumRows()
	}
	s.EqualValues(1, totalRows, "committed row should be visible")
}

func (s *IcebergSuite) TestIceberg_TransactionRollback() {
	ctx := context.Background()

	_, err := s.client.ExecuteUpdate(ctx,
		"CREATE TABLE txn_rollback (id INTEGER, val VARCHAR)")
	s.Require().NoError(err)

	tx, err := s.client.BeginTransaction(ctx)
	s.Require().NoError(err)

	_, err = tx.ExecuteUpdate(ctx,
		"INSERT INTO txn_rollback VALUES (1, 'rolled_back')")
	s.Require().NoError(err)

	s.Require().NoError(tx.Rollback(ctx))

	recs := s.execQuery("SELECT * FROM txn_rollback")
	defer releaseRecs(recs)

	var totalRows int64
	for _, rec := range recs {
		totalRows += rec.NumRows()
	}
	s.EqualValues(0, totalRows, "rolled-back row should not be visible")
}

// TestIceberg_MissingTableKeepsPoolAlive guards the pool against a poisoned
// default schema. DuckDB-Iceberg answers a table lookup that misses by asking
// the catalog whether the *schema* exists, and if it does not, marks its
// instance-wide cache entry non-existent for good. `lake.default` is the
// current schema, so one unqualified typo against a catalog with no `default`
// namespace made every later `USE lake."default"` fail — and with it the boot
// of every replacement connection, until the pool ran dry and every query,
// `SELECT 1` included, timed out.
func (s *IcebergSuite) TestIceberg_MissingTableKeepsPoolAlive() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// The poisoning lookup. The binder may reject it at GetFlightInfo or at
	// DoGet; either way it must fail.
	info, err := s.client.Execute(ctx, "SELECT * FROM no_such_table")
	if err == nil {
		var rdr *flight.Reader
		rdr, err = s.client.DoGet(ctx, info.Endpoint[0].Ticket)
		if err == nil {
			for rdr.Next() {
			}
			err = rdr.Err()
			rdr.Release()
		}
	}
	s.Require().Error(err, "query against a missing table must fail")

	// Recycle every pooled connection: DDL marks its connection dirty, so
	// the pool closes it and boots a replacement, which runs the boot SQL
	// against the (possibly poisoned) catalog. (A SET did, before the main
	// instance locked its configuration.)
	for range 2 * poolSize {
		_, err := s.client.ExecuteUpdate(ctx, "CREATE TEMP TABLE recycle AS SELECT 1 AS i")
		s.Require().NoError(err)
	}

	recs := s.execQuery("SELECT current_database() || '.' || current_schema()")
	defer releaseRecs(recs)
	s.Require().Len(recs, 1)
	s.Equal("lake.default", recs[0].Column(0).ValueStr(0),
		"replacement connections should still boot into lake.default")
}

// TestIceberg_NaN: NaN in an Iceberg DOUBLE column is found by the filters a
// client writes for it. DuckDB 2.0 prunes Parquet row groups on min/max that
// leave NaN out; the boot's parquet_can_have_nan covers files written without a
// nan_count (internal/engine TestParquetNaNOutsideStatistics), and this covers
// a table DuckFlight writes itself.
func (s *IcebergSuite) TestIceberg_NaN() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const table = "lake.default.nan_values"
	_, err := s.client.ExecuteUpdate(ctx, "DROP TABLE IF EXISTS "+table)
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "CREATE TABLE "+table+" (x DOUBLE)")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "INSERT INTO "+table+" VALUES (1), (2), ('NaN'::DOUBLE), (3)")
	s.Require().NoError(err)

	for _, where := range []string{"isnan(x)", "x = 'NaN'::DOUBLE", "x > 100"} {
		recs := s.execQuery("SELECT count(*)::VARCHAR FROM " + table + " WHERE " + where)
		s.Require().Len(recs, 1)
		s.Equal("1", recs[0].Column(0).ValueStr(0), where)
		releaseRecs(recs)
	}
}

// TestIceberg_FormatVersion2: tables DuckFlight creates stay Iceberg format v2,
// and a DELETE writes Parquet position deletes rather than v3 deletion vectors.
// Every other reader of the lake (Rill on DuckDB 1.5, pyiceberg in
// iceberg-maintenance) has to keep reading what DuckFlight writes.
func (s *IcebergSuite) TestIceberg_FormatVersion2() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const table = "format_v2"
	_, err := s.client.ExecuteUpdate(ctx, "DROP TABLE IF EXISTS lake.default."+table)
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "CREATE TABLE lake.default."+table+" (i INT)")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "INSERT INTO lake.default."+table+" VALUES (1), (2)")
	s.Require().NoError(err)
	_, err = s.client.ExecuteUpdate(ctx, "DELETE FROM lake.default."+table+" WHERE i = 1")
	s.Require().NoError(err)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		s.lake.catalogURL+"/v1/"+s.lake.warehouseID+"/namespaces/default/tables/"+table, nil)
	s.Require().NoError(err)
	resp, err := http.DefaultClient.Do(req)
	s.Require().NoError(err)
	defer func() { _ = resp.Body.Close() }()
	s.Require().Equal(http.StatusOK, resp.StatusCode)
	var loaded struct {
		Metadata struct {
			FormatVersion int `json:"format-version"`
		} `json:"metadata"`
	}
	s.Require().NoError(json.NewDecoder(resp.Body).Decode(&loaded))
	s.Equal(2, loaded.Metadata.FormatVersion)

	recs := s.execQuery("SELECT string_agg(DISTINCT content || ':' || file_format, ',') FROM iceberg_metadata('lake.default." + table + "') WHERE content <> 'DATA'")
	defer releaseRecs(recs)
	s.Require().Len(recs, 1)
	s.Equal("POSITION_DELETES:parquet", recs[0].Column(0).ValueStr(0))
}

// TestIceberg_MultiStatementRunsOnce: multi-statement SQL leaves the same rows
// on an Iceberg table as it does in memory, its leading statements not run twice.
func (s *IcebergSuite) TestIceberg_MultiStatementRunsOnce() {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	const table = "lake.default.multi_stmt"
	count := func() string {
		recs := s.execQuery("SELECT count(*)::VARCHAR FROM " + table)
		defer releaseRecs(recs)
		s.Require().Len(recs, 1)
		return recs[0].Column(0).ValueStr(0)
	}
	cases := []struct {
		name string
		run  func() error
		want string
	}{
		{"update", func() error {
			_, err := s.client.ExecuteUpdate(ctx, "INSERT INTO "+table+" VALUES (1); INSERT INTO "+table+" VALUES (2)")
			return err
		}, "2"},
		{"doget", func() error {
			info, err := s.client.Execute(ctx, "INSERT INTO "+table+" VALUES (1); SELECT 1")
			if err != nil {
				return err
			}
			rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
			if err != nil {
				return err
			}
			defer rdr.Release()
			for rdr.Next() {
			}
			return rdr.Err()
		}, "1"},
		{"flight transaction", func() error {
			tx, err := s.client.BeginTransaction(ctx)
			if err != nil {
				return err
			}
			if _, err := tx.ExecuteUpdate(ctx, "INSERT INTO "+table+" VALUES (1); INSERT INTO "+table+" VALUES (2)"); err != nil {
				return err
			}
			return tx.Commit(ctx)
		}, "2"},
		{"prepared", func() error {
			st, err := s.client.Prepare(ctx, "INSERT INTO "+table+" VALUES (1); INSERT INTO "+table+" VALUES (2)")
			if err != nil {
				return err
			}
			defer func() { _ = st.Close(ctx) }()
			_, err = st.ExecuteUpdate(ctx)
			return err
		}, "2"},
		{"script with its own transaction", func() error {
			_, err := s.client.ExecuteUpdate(ctx, "BEGIN TRANSACTION; INSERT INTO "+table+" VALUES (1); COMMIT")
			return err
		}, "1"},
	}
	for _, tc := range cases {
		s.Run(tc.name, func() {
			_, err := s.client.ExecuteUpdate(ctx, "DROP TABLE IF EXISTS "+table)
			s.Require().NoError(err)
			_, err = s.client.ExecuteUpdate(ctx, "CREATE TABLE "+table+" (i INTEGER)")
			s.Require().NoError(err)

			s.Require().NoError(tc.run())
			s.Equal(tc.want, count())
		})
	}
}

// TestIceberg_DescribedParameters: DuckDB resolves parameter types against a
// table in the catalog as it does against one of its own.
func (s *IcebergSuite) TestIceberg_DescribedParameters() {
	ctx := context.Background()
	jdbc, err := flightsql.NewClient(s.server.Addr().String(), nil, nil,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUserAgent("JDBC Flight SQL Driver 20.0.0"))
	s.Require().NoError(err)
	defer func() { _ = jdbc.Close() }()
	_, err = s.client.ExecuteUpdate(ctx,
		"CREATE TABLE test_params (id INTEGER, name VARCHAR, amount DECIMAL(38,9), day DATE, ts TIMESTAMP)")
	s.Require().NoError(err)

	run := func(query, rows string, exec func(*flightsql.PreparedStatement)) {
		prep, err := jdbc.Prepare(ctx, query)
		s.Require().NoError(err)
		defer func() { _ = prep.Close(ctx) }()
		s.Require().NotNil(prep.ParameterSchema(), query)
		rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, prep.ParameterSchema(), strings.NewReader(rows))
		s.Require().NoError(err)
		defer rec.Release()
		prep.SetParameters(rec)
		exec(prep)
	}
	run("INSERT INTO test_params VALUES (?, ?, ?, ?, ?)", `[
		{"1": 1, "2": "alice", "3": "124567900.123457001", "4": "2024-02-29", "5": "2024-02-29 01:02:03.004"},
		{"1": 2, "2": null, "3": null, "4": null, "5": null}]`,
		func(prep *flightsql.PreparedStatement) {
			n, err := prep.ExecuteUpdate(ctx)
			s.Require().NoError(err)
			s.EqualValues(2, n)
		})
	run("SELECT amount::VARCHAR || ' ' || ts::VARCHAR FROM test_params WHERE id < ? AND amount = ? AND day = ?",
		`[{"1": 5000000000, "2": "124567900.123457001", "3": "2024-02-29"}]`,
		func(prep *flightsql.PreparedStatement) {
			info, err := prep.Execute(ctx)
			s.Require().NoError(err)
			rdr, err := jdbc.DoGet(ctx, info.Endpoint[0].Ticket)
			s.Require().NoError(err)
			defer rdr.Release()
			s.Require().True(rdr.Next())
			s.EqualValues(1, rdr.RecordBatch().NumRows())
			s.Equal("124567900.123457001 2024-02-29 01:02:03.004", rdr.RecordBatch().Column(0).ValueStr(0))
		})
}

// TestIceberg_BulkIngest: ADBC bulk ingest (DoPut CommandStatementIngest)
// writes to every kind of target while the lake is the default database —
// unqualified and qualified lake tables, a table in DuckDB's own memory
// database, in autocommit and inside a Flight transaction. It used to fail
// for all of them: the rows were exposed through a view, and DuckDB creates
// that view in the default database, which the Iceberg catalog refuses.
func (s *IcebergSuite) TestIceberg_BulkIngest() {
	ctx := context.Background()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	ingest := func(catalog, schemaName, table string, opts *flightsql.TableDefinitionOptions,
		txn flightsql.Transaction, rows ...string,
	) (int64, error) {
		var recs []arrow.RecordBatch
		for _, js := range rows {
			rec, _, err := array.RecordFromJSON(s.mem, schema, strings.NewReader(js))
			s.Require().NoError(err)
			defer rec.Release()
			recs = append(recs, rec)
		}
		rdr, err := array.NewRecordReader(schema, recs)
		s.Require().NoError(err)
		defer rdr.Release()
		req := &flightsql.ExecuteIngestOpts{Table: table, TableDefinitionOptions: opts, TransactionId: txn}
		if catalog != "" {
			req.Catalog = &catalog
		}
		if schemaName != "" {
			req.Schema = &schemaName
		}
		return s.client.ExecuteIngest(ctx, rdr, req)
	}
	create := &flightsql.TableDefinitionOptions{
		IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
		IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
	}
	appendOnly := &flightsql.TableDefinitionOptions{
		IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionFail,
		IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
	}
	replace := &flightsql.TableDefinitionOptions{
		IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
		IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionReplace,
	}
	scalar := func(query string) string {
		recs := s.execQuery(query)
		defer releaseRecs(recs)
		s.Require().Len(recs, 1, query)
		return recs[0].Column(0).ValueStr(0)
	}

	for _, tc := range []struct{ name, catalog, schema, table, qualified string }{
		{"lake unqualified", "", "", "ingest_lake", `lake."default".ingest_lake`},
		{"lake qualified", "lake", "default", "ingest_lake_q", `lake."default".ingest_lake_q`},
		{"memory", "memory", "main", "ingest_mem", "memory.main.ingest_mem"},
	} {
		s.Run(tc.name, func() {
			n, err := ingest(tc.catalog, tc.schema, tc.table, create, nil,
				`[{"id": 1, "name": "a"}, {"id": 2, "name": null}]`, `[{"id": 3, "name": "c"}]`)
			s.Require().NoError(err)
			s.EqualValues(3, n)

			n, err = ingest(tc.catalog, tc.schema, tc.table, appendOnly, nil, `[{"id": 4, "name": "d"}]`)
			s.Require().NoError(err)
			s.EqualValues(1, n)
			s.Equal("4 10 a,c,d", scalar(
				"SELECT count(*) || ' ' || sum(id) || ' ' || string_agg(name, ',' ORDER BY id) FROM "+tc.qualified))

			n, err = ingest(tc.catalog, tc.schema, tc.table, replace, nil, `[{"id": 7, "name": "g"}]`)
			s.Require().NoError(err)
			s.EqualValues(1, n)
			s.Equal("1 7", scalar("SELECT count(*) || ' ' || sum(id) FROM "+tc.qualified))

			// Inside a Flight transaction: rolled back, then committed.
			for _, commit := range []bool{false, true} {
				tx, err := s.client.BeginTransaction(ctx)
				s.Require().NoError(err)
				n, err = ingest(tc.catalog, tc.schema, tc.table, appendOnly, tx.ID(), `[{"id": 8, "name": "h"}]`)
				s.Require().NoError(err)
				s.EqualValues(1, n)
				if commit {
					s.Require().NoError(tx.Commit(ctx))
				} else {
					s.Require().NoError(tx.Rollback(ctx))
				}
			}
			s.Equal("2 15", scalar("SELECT count(*) || ' ' || sum(id) FROM "+tc.qualified))
		})
	}

	// A transaction that already wrote to the lake can still ingest into it:
	// nothing the ingest does touches another database.
	s.Run("after a write in the same transaction", func() {
		tx, err := s.client.BeginTransaction(ctx)
		s.Require().NoError(err)
		_, err = tx.ExecuteUpdate(ctx, "INSERT INTO ingest_lake VALUES (20, 't')")
		s.Require().NoError(err)
		n, err := ingest("", "", "ingest_lake", appendOnly, tx.ID(), `[{"id": 21, "name": "u"}]`)
		s.Require().NoError(err)
		s.EqualValues(1, n)
		s.Require().NoError(tx.Commit(ctx))
		s.Equal("4 56", scalar("SELECT count(*) || ' ' || sum(id) FROM ingest_lake"))
	})
}

// ---------------------------------------------------------------------------
// Run
// ---------------------------------------------------------------------------

func TestIcebergSuite(t *testing.T) {
	suite.Run(t, new(IcebergSuite))
}
