// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// This file is adapted from arrow/flight/flightsql/sqlite_server_test.go in
// Apache Arrow Go (https://github.com/apache/arrow-go). FairTier changed it to
// test DuckFlight instead of the SQLite example server, and added tests.

//go:build duckdb_arrow

package server_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql/schema_ref"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/fairtier/duckflight/internal/config"
	"github.com/fairtier/duckflight/internal/server"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// ---------------------------------------------------------------------------
// Suite setup
// ---------------------------------------------------------------------------

type DuckFlightSQLSuite struct {
	suite.Suite

	server flight.Server
	srv    *server.DuckFlightSQLServer
	client *flightsql.Client
	mem    *memory.CheckedAllocator
}

func (s *DuckFlightSQLSuite) SetupSuite() {
	ensureTestMetrics()

	srv, err := server.New(&config.Config{
		MemoryLimit:  "512MB",
		MaxThreads:   2,
		QueryTimeout: "10s",
		PoolSize:     4,
	})
	s.Require().NoError(err, "failed to create duckflight server")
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
}

func (s *DuckFlightSQLSuite) TearDownSuite() {
	if s.client != nil {
		_ = s.client.Close()
	}
	if s.server != nil {
		s.server.Shutdown()
	}
	// Shutting the Flight server down leaves the DuckDB engine, its pooled
	// connections and its reapers running; only Close releases them.
	if s.srv != nil {
		_ = s.srv.Close()
	}
}

func (s *DuckFlightSQLSuite) SetupTest() {
	s.mem = memory.NewCheckedAllocator(memory.DefaultAllocator)
	s.client.Alloc = s.mem
	s.srv.Alloc = s.mem

	// Clean up tables/views that other tests may have created.
	s.seedSQL(`DROP TABLE IF EXISTS ingest_create_append`)
	s.seedSQL(`DROP TABLE IF EXISTS ingest_multi_batch`)
	s.seedSQL(`DROP TABLE IF EXISTS ingest_replace`)
	s.seedSQL(`DROP TABLE IF EXISTS ingest_txn`)
	s.seedSQL(`DROP TABLE IF EXISTS ingest_empty`)
	s.seedSQL(`DROP TABLE IF EXISTS test_ddl_via_update`)
	s.seedSQL(`DROP TABLE IF EXISTS fk_child_table`)
	s.seedSQL(`DROP TABLE IF EXISTS fk_pk_table`)
	s.seedSQL(`DROP TABLE IF EXISTS emptyTable`)

	// Seed canonical test tables fresh for each test.
	s.seedSQL(`CREATE OR REPLACE TABLE foreignTable (id INTEGER PRIMARY KEY, foreignName VARCHAR, value BIGINT)`)
	s.seedSQL(`INSERT INTO foreignTable VALUES (1, 'one', 1)`)
	s.seedSQL(`DROP TABLE IF EXISTS intTable`)
	s.seedSQL(`DROP SEQUENCE IF EXISTS intTable_id_seq`)
	s.seedSQL(`CREATE SEQUENCE intTable_id_seq START 100`)
	s.seedSQL(`CREATE TABLE intTable (id INTEGER DEFAULT nextval('intTable_id_seq') PRIMARY KEY, keyName VARCHAR, value BIGINT, foreignId BIGINT)`)
	s.seedSQL(`INSERT INTO intTable VALUES (1, 'one', 1, 1), (2, 'zero', 0, 1), (3, 'negative one', -1, 1), (4, NULL, NULL, NULL)`)
}

func (s *DuckFlightSQLSuite) TearDownTest() {
	waitQuiescent(s.T(), s.srv)
	s.Assert().Equal(0, s.srv.OpenTransactionCount(), "leaked transactions")
	s.Assert().Equal(0, s.srv.PreparedStatementCount(), "leaked prepared statements")
	s.Assert().Equal(0, s.srv.ActiveQueryCount(), "leaked active queries")
	pool := s.srv.Engine().Pool
	s.Assert().Equal(pool.Cap(), pool.Len(), "pool connections not returned")

	s.srv.Alloc = memory.DefaultAllocator
	s.mem.AssertSize(s.T(), 0)
}

// waitQuiescent waits for the server to finish tearing down whatever the test
// just did, up to a short deadline.
//
// A DoGet stream is served from a goroutine that outlives the client call: a
// client that stops reading early (or simply releases its reader) returns
// before the server has completed the batch, released its connection and
// marked the query done. Sampling the counters the instant the last client
// call returns therefore races with normal teardown. Waiting makes the
// assertions test what they mean — that nothing leaks — instead of how fast
// the server unwinds. A real leak never settles, so it still fails, just a
// couple of seconds later.
func waitQuiescent(t *testing.T, srv *server.DuckFlightSQLServer) {
	t.Helper()
	pool := srv.Engine().Pool
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if srv.OpenTransactionCount() == 0 &&
			srv.PreparedStatementCount() == 0 &&
			srv.ActiveQueryCount() == 0 &&
			pool.Len() == pool.Cap() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

func (s *DuckFlightSQLSuite) seedSQL(sql string) {
	s.T().Helper()
	err := server.SeedSQL(context.Background(), sql)
	s.Require().NoError(err, "seedSQL failed: %s", sql)
}

func (s *DuckFlightSQLSuite) fromJSON(dt arrow.DataType, json string) arrow.Array {
	arr, _, _ := array.FromJSON(s.mem, dt, strings.NewReader(json))
	return arr
}

func (s *DuckFlightSQLSuite) execCountQuery() int64 {
	info, err := s.client.Execute(context.Background(), "SELECT COUNT(*) FROM intTable")
	s.NoError(err)
	rdr, err := s.client.DoGet(context.Background(), info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()
	rec, err := rdr.Read()
	s.NoError(err)
	return rec.Column(0).(*array.Int64).Value(0)
}

// =========================================================================
// M2: Query execution
// =========================================================================

func (s *DuckFlightSQLSuite) TestCommandStatementQuery() {
	ctx := context.Background()
	info, err := s.client.Execute(ctx, "SELECT * FROM intTable")
	s.NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.NotNil(rec)
	rec.Retain()
	defer rec.Release()
	s.False(rdr.Next())

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "keyName", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "value", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "foreignId", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)

	s.Truef(expectedSchema.Equal(rec.Schema()), "expected: %s\ngot: %s", expectedSchema, rec.Schema())

	idarr := s.fromJSON(arrow.PrimitiveTypes.Int32, `[1, 2, 3, 4]`)
	defer idarr.Release()
	keyarr := s.fromJSON(arrow.BinaryTypes.String, `["one", "zero", "negative one", null]`)
	defer keyarr.Release()
	valarr := s.fromJSON(arrow.PrimitiveTypes.Int64, `[1, 0, -1, null]`)
	defer valarr.Release()
	foreignarr := s.fromJSON(arrow.PrimitiveTypes.Int64, `[1, 1, 1, null]`)
	defer foreignarr.Release()

	expectedRec := array.NewRecordBatch(expectedSchema, []arrow.Array{idarr, keyarr, valarr, foreignarr}, 4)
	defer expectedRec.Release()

	s.Truef(array.RecordEqual(expectedRec, rec), "expected: %s\ngot: %s", expectedRec, rec)
}

func (s *DuckFlightSQLSuite) TestCommandStatementQueryEmpty() {
	ctx := context.Background()
	s.seedSQL("CREATE OR REPLACE TABLE emptyTable (id INTEGER)")

	info, err := s.client.Execute(ctx, "SELECT * FROM emptyTable")
	s.NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}, nil)
	s.Truef(expectedSchema.Equal(rdr.Schema()), "expected: %s\ngot: %s", expectedSchema, rdr.Schema())

	var total int64
	for rdr.Next() {
		total += rdr.RecordBatch().NumRows()
	}
	s.Equal(int64(0), total)
}

func (s *DuckFlightSQLSuite) TestCommandStatementQuerySyntaxError() {
	ctx := context.Background()
	info, err := s.client.Execute(ctx, "SELECTTTT NOTHING")
	s.Require().NoError(err, "Execute should succeed (errors deferred to DoGet)")

	_, err = s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Error(err, "DoGet should fail for invalid SQL")
}

func (s *DuckFlightSQLSuite) TestCommandStatementQueryMultipleBatches() {
	ctx := context.Background()
	info, err := s.client.Execute(ctx, "SELECT * FROM range(10000) t(id)")
	s.NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	var total int64
	for rdr.Next() {
		rec := rdr.RecordBatch()
		rec.Retain()
		total += rec.NumRows()
		rec.Release()
	}
	s.Equal(int64(10000), total)
}

func (s *DuckFlightSQLSuite) TestCommandStatementQuerySchemaTypes() {
	ctx := context.Background()
	query := `SELECT
		42::INTEGER AS int_col,
		3.14::DOUBLE AS double_col,
		'hello'::VARCHAR AS str_col,
		true::BOOLEAN AS bool_col,
		DATE '2025-01-15' AS date_col`

	info, err := s.client.Execute(ctx, query)
	s.NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.NotNil(rec)
	rec.Retain()
	defer rec.Release()
	s.False(rdr.Next())

	schema := rec.Schema()
	s.Equal(5, schema.NumFields())
	s.Equal("int_col", schema.Field(0).Name)
	s.Equal(arrow.PrimitiveTypes.Int32, schema.Field(0).Type)
	s.Equal("double_col", schema.Field(1).Name)
	s.Equal(arrow.PrimitiveTypes.Float64, schema.Field(1).Type)
	s.Equal("str_col", schema.Field(2).Name)
	s.Equal(arrow.BinaryTypes.String, schema.Field(2).Type)
	s.Equal("bool_col", schema.Field(3).Name)
	s.Equal(arrow.FixedWidthTypes.Boolean, schema.Field(3).Type)
	s.Equal("date_col", schema.Field(4).Name)
	s.Equal(arrow.FixedWidthTypes.Date32, schema.Field(4).Type)
}

// =========================================================================
// M3: Metadata
// =========================================================================

func (s *DuckFlightSQLSuite) TestCommandGetCatalogs() {
	ctx := context.Background()
	info, err := s.client.GetCatalogs(ctx)
	s.NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	s.True(rdr.Schema().Equal(schema_ref.Catalogs), rdr.Schema().String())

	catalog := s.fromJSON(arrow.BinaryTypes.String, `["memory", "system", "temp"]`)
	defer catalog.Release()
	expected := array.NewRecordBatch(schema_ref.Catalogs, []arrow.Array{catalog}, 3)
	defer expected.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.NotNil(rec)
	rec.Retain()
	defer rec.Release()
	s.Truef(array.RecordEqual(expected, rec), "expected: %s\ngot: %s", expected, rec)

	s.False(rdr.Next())
}

// TestCommandGetDbSchemas checks the unfiltered listing. Per the Flight SQL
// spec an omitted catalog must not narrow the result; defaulting to the
// current database instead would hide every ATTACHed catalog, so an Iceberg
// lake would never show up in a client's schema tree.
func (s *DuckFlightSQLSuite) TestCommandGetDbSchemas() {
	ctx := context.Background()
	info, err := s.client.GetDBSchemas(ctx, &flightsql.GetDBSchemasOpts{})
	s.NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	s.True(rdr.Schema().Equal(schema_ref.DBSchemas), rdr.Schema().String())

	got := make(map[string]bool)
	for rdr.Next() {
		rec := rdr.RecordBatch()
		catalogs := rec.Column(0).(*array.String)
		schemas := rec.Column(1).(*array.String)
		for i := 0; i < int(rec.NumRows()); i++ {
			got[catalogs.Value(i)+"."+schemas.Value(i)] = true
		}
	}
	s.NoError(rdr.Err())

	s.True(got["memory.main"], "expected memory.main, got %v", got)
	s.True(got["temp.main"], "expected temp.main to be listed, got %v", got)
}

// TestCommandGetDbSchemasFiltered checks that an explicit catalog still
// narrows the result.
func (s *DuckFlightSQLSuite) TestCommandGetDbSchemasFiltered() {
	ctx := context.Background()
	info, err := s.client.GetDBSchemas(ctx, &flightsql.GetDBSchemasOpts{Catalog: new("memory")})
	s.NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	catalog := s.fromJSON(arrow.BinaryTypes.String, `["memory"]`)
	defer catalog.Release()
	schema := s.fromJSON(arrow.BinaryTypes.String, `["main"]`)
	defer schema.Release()
	expected := array.NewRecordBatch(schema_ref.DBSchemas, []arrow.Array{catalog, schema}, 1)
	defer expected.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.NotNil(rec)
	rec.Retain()
	defer rec.Release()
	s.Truef(array.RecordEqual(expected, rec), "expected: %s\ngot: %s", expected, rec)

	s.False(rdr.Next())
}

func (s *DuckFlightSQLSuite) TestCommandGetTables() {
	ctx := context.Background()
	info, err := s.client.GetTables(ctx, &flightsql.GetTablesOpts{
		DbSchemaFilterPattern: new("main"),
	})
	s.NoError(err)
	s.NotNil(info)

	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	catalogName := s.fromJSON(arrow.BinaryTypes.String, `["memory", "memory"]`)
	defer catalogName.Release()
	schemaName := s.fromJSON(arrow.BinaryTypes.String, `["main", "main"]`)
	defer schemaName.Release()
	tableName := s.fromJSON(arrow.BinaryTypes.String, `["foreignTable", "intTable"]`)
	defer tableName.Release()
	tableType := s.fromJSON(arrow.BinaryTypes.String, `["BASE TABLE", "BASE TABLE"]`)
	defer tableType.Release()

	expectedRec := array.NewRecordBatch(schema_ref.Tables, []arrow.Array{catalogName, schemaName, tableName, tableType}, 2)
	defer expectedRec.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.NotNil(rec)
	rec.Retain()
	defer rec.Release()
	s.False(rdr.Next())

	s.Truef(array.RecordEqual(expectedRec, rec), "expected: %s\ngot: %s", expectedRec, rec)
}

func (s *DuckFlightSQLSuite) TestCommandGetTablesWithTableFilter() {
	ctx := context.Background()
	info, err := s.client.GetTables(ctx, &flightsql.GetTablesOpts{
		TableNameFilterPattern: new("int%"),
	})
	s.NoError(err)
	s.NotNil(info)

	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	catalog := s.fromJSON(arrow.BinaryTypes.String, `["memory"]`)
	defer catalog.Release()
	schema := s.fromJSON(arrow.BinaryTypes.String, `["main"]`)
	defer schema.Release()
	table := s.fromJSON(arrow.BinaryTypes.String, `["intTable"]`)
	defer table.Release()
	tabletype := s.fromJSON(arrow.BinaryTypes.String, `["BASE TABLE"]`)
	defer tabletype.Release()

	expected := array.NewRecordBatch(schema_ref.Tables, []arrow.Array{catalog, schema, table, tabletype}, 1)
	defer expected.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.NotNil(rec)
	rec.Retain()
	defer rec.Release()
	s.False(rdr.Next())
	s.NoError(rdr.Err())

	s.Truef(array.RecordEqual(expected, rec), "expected: %s\ngot: %s", expected, rec)
}

func (s *DuckFlightSQLSuite) TestCommandGetTablesWithTableTypesFilter() {
	ctx := context.Background()
	info, err := s.client.GetTables(ctx, &flightsql.GetTablesOpts{
		Catalog:               new("memory"),
		DbSchemaFilterPattern: new("main"),
		TableTypes:            []string{"VIEW"},
	})
	s.NoError(err)

	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	s.True(schema_ref.Tables.Equal(rdr.Schema()), rdr.Schema().String())

	var total int64
	for rdr.Next() {
		total += rdr.RecordBatch().NumRows()
	}
	s.Equal(int64(0), total, "expected no tables matching VIEW type filter")
}

func (s *DuckFlightSQLSuite) TestCommandGetTablesWithExistingTableTypeFilter() {
	ctx := context.Background()
	info, err := s.client.GetTables(ctx, &flightsql.GetTablesOpts{
		DbSchemaFilterPattern: new("main"),
		TableTypes:            []string{"BASE TABLE"},
	})
	s.NoError(err)
	s.NotNil(info)

	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	catalogName := s.fromJSON(arrow.BinaryTypes.String, `["memory", "memory"]`)
	defer catalogName.Release()
	schemaName := s.fromJSON(arrow.BinaryTypes.String, `["main", "main"]`)
	defer schemaName.Release()
	tableName := s.fromJSON(arrow.BinaryTypes.String, `["foreignTable", "intTable"]`)
	defer tableName.Release()
	tableType := s.fromJSON(arrow.BinaryTypes.String, `["BASE TABLE", "BASE TABLE"]`)
	defer tableType.Release()

	expectedRec := array.NewRecordBatch(schema_ref.Tables, []arrow.Array{catalogName, schemaName, tableName, tableType}, 2)
	defer expectedRec.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.NotNil(rec)
	rec.Retain()
	defer rec.Release()
	s.False(rdr.Next())

	s.Truef(array.RecordEqual(expectedRec, rec), "expected: %s\ngot: %s", expectedRec, rec)
}

func (s *DuckFlightSQLSuite) TestCommandGetTablesWithIncludedSchemasNoFilter() {
	ctx := context.Background()
	info, err := s.client.GetTables(ctx, &flightsql.GetTablesOpts{
		IncludeSchema: true,
	})
	s.NoError(err)
	s.NotNil(info)

	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	s.True(rdr.Next())
	s.False(rdr.Next())
	s.NoError(rdr.Err())
}

func (s *DuckFlightSQLSuite) TestCommandGetTablesWithIncludedSchemas() {
	ctx := context.Background()
	info, err := s.client.GetTables(ctx, &flightsql.GetTablesOpts{
		TableNameFilterPattern: new("int%"),
		IncludeSchema:          true,
	})
	s.NoError(err)
	s.NotNil(info)

	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	catalog := s.fromJSON(arrow.BinaryTypes.String, `["memory"]`)
	schemaName := s.fromJSON(arrow.BinaryTypes.String, `["main"]`)
	table := s.fromJSON(arrow.BinaryTypes.String, `["intTable"]`)
	tabletype := s.fromJSON(arrow.BinaryTypes.String, `["BASE TABLE"]`)

	tableSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true, Metadata: arrow.MetadataFrom(map[string]string{flightsql.TypeNameKey: "INTEGER"})},
		{Name: "keyName", Type: arrow.BinaryTypes.String, Nullable: true, Metadata: arrow.MetadataFrom(map[string]string{flightsql.TypeNameKey: "VARCHAR"})},
		{Name: "value", Type: arrow.PrimitiveTypes.Int64, Nullable: true, Metadata: arrow.MetadataFrom(map[string]string{flightsql.TypeNameKey: "BIGINT"})},
		{Name: "foreignId", Type: arrow.PrimitiveTypes.Int64, Nullable: true, Metadata: arrow.MetadataFrom(map[string]string{flightsql.TypeNameKey: "BIGINT"})},
	}, nil)
	schemaBuf := flight.SerializeSchema(tableSchema, s.mem)
	binaryBldr := array.NewBinaryBuilder(s.mem, arrow.BinaryTypes.Binary)
	binaryBldr.Append(schemaBuf)
	schemaCol := binaryBldr.NewArray()

	expected := array.NewRecordBatch(schema_ref.TablesWithIncludedSchema, []arrow.Array{catalog, schemaName, table, tabletype, schemaCol}, 1)
	defer func() {
		catalog.Release()
		schemaName.Release()
		table.Release()
		tabletype.Release()
		binaryBldr.Release()
		schemaCol.Release()
		expected.Release()
	}()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.NotNil(rec)
	rec.Retain()
	defer rec.Release()
	s.False(rdr.Next())
	s.NoError(rdr.Err())

	s.Truef(array.RecordEqual(expected, rec), "expected: %s\ngot: %s", expected, rec)
}

// TestTableSchemaMatchesQuery pins GetTables' table schema to the types a query
// of the same table returns. ODBC's SQLColumns and JDBC's getColumns read the
// former, so a column that the table schema calls text while its rows arrive
// as a decimal shows up in Excel's navigator as text. DECIMAL was exactly that:
// information_schema spells it "DECIMAL(18,2)", which no case matched.
func (s *DuckFlightSQLSuite) TestTableSchemaMatchesQuery() {
	ctx := context.Background()
	s.seedSQL(`DROP TABLE IF EXISTS typed_cols`)
	s.seedSQL(`CREATE TABLE typed_cols (
		b BOOLEAN, i8 TINYINT, i16 SMALLINT, i32 INTEGER, i64 BIGINT,
		u8 UTINYINT, u16 USMALLINT, u32 UINTEGER, u64 UBIGINT, h HUGEINT, uh UHUGEINT,
		f FLOAT, d DOUBLE, d4 DECIMAL(4,1), d18 DECIMAL(18,2), d38 DECIMAL(38,9), dflt DECIMAL,
		s VARCHAR, s10 VARCHAR(10), blob BLOB, bits BIT, uuid UUID,
		dt DATE, t TIME, tns TIME_NS, ttz TIMETZ,
		ts TIMESTAMP, ts_s TIMESTAMP_S, ts_ms TIMESTAMP_MS, ts_ns TIMESTAMP_NS, tstz TIMESTAMPTZ,
		iv INTERVAL,
		-- Still text in the table schema, nested or dictionary in the rows:
		lst INTEGER[], st STRUCT(x INTEGER), mp MAP(VARCHAR, INTEGER)
	)`)
	defer s.seedSQL(`DROP TABLE IF EXISTS typed_cols`)
	stillText := map[string]bool{"lst": true, "st": true, "mp": true}

	info, err := s.client.GetTables(ctx, &flightsql.GetTablesOpts{
		TableNameFilterPattern: new("typed_cols"),
		IncludeSchema:          true,
	})
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()
	s.Require().True(rdr.Next(), "no table")
	rec := rdr.RecordBatch()
	s.Require().EqualValues(1, rec.NumRows())
	tableSchema, err := flight.DeserializeSchema(rec.Column(4).(*array.Binary).Value(0), s.mem)
	s.Require().NoError(err)

	qinfo, err := s.client.Execute(ctx, "SELECT * FROM typed_cols")
	s.Require().NoError(err)
	qrdr, err := s.client.DoGet(ctx, qinfo.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer qrdr.Release()
	querySchema := qrdr.Schema()

	s.Require().Equal(querySchema.NumFields(), tableSchema.NumFields())
	for i, qf := range querySchema.Fields() {
		tf := tableSchema.Field(i)
		s.Equal(qf.Name, tf.Name)
		if stillText[tf.Name] {
			s.Equal(arrow.BinaryTypes.String, tf.Type, tf.Name)
			continue
		}
		s.Truef(arrow.TypeEqual(qf.Type, tf.Type), "%s: query returns %s, table schema says %s", tf.Name, qf.Type, tf.Type)
	}

	// SQLColumns' COLUMN_SIZE and DECIMAL_DIGITS of a decimal come from
	// these keys, not from the Arrow type.
	for name, want := range map[string][2]int32{"d4": {4, 1}, "d18": {18, 2}, "d38": {38, 9}, "dflt": {18, 3}} {
		f, ok := tableSchema.FieldsByName(name)
		s.Require().True(ok, name)
		md := flightsql.ColumnMetadata{Data: &f[0].Metadata}
		p, okP := md.Precision()
		sc, okS := md.Scale()
		s.True(okP && okS, name)
		s.Equal(want, [2]int32{p, sc}, name)
	}
}

func (s *DuckFlightSQLSuite) TestCommandGetTableTypes() {
	ctx := context.Background()
	info, err := s.client.GetTableTypes(ctx)
	s.NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	expected := s.fromJSON(arrow.BinaryTypes.String, `["BASE TABLE", "LOCAL TEMPORARY", "VIEW"]`)
	defer expected.Release()
	expectedRec := array.NewRecordBatch(schema_ref.TableTypes, []arrow.Array{expected}, 3)
	defer expectedRec.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.Truef(array.RecordEqual(expectedRec, rec), "expected: %s\ngot: %s", expectedRec, rec)
	s.False(rdr.Next())
}

// =========================================================================
// M4+M5: Statement updates & prepared statements (TDD — fail until implemented)
// =========================================================================

func (s *DuckFlightSQLSuite) TestCommandStatementUpdate() {
	ctx := context.Background()
	result, err := s.client.ExecuteUpdate(ctx, `INSERT INTO intTable (keyName, value) VALUES
		('KEYNAME1', 1001), ('KEYNAME2', 1002), ('KEYNAME3', 1003)`)
	s.NoError(err)
	s.EqualValues(3, result)

	result, err = s.client.ExecuteUpdate(ctx, `UPDATE intTable SET keyName = 'KEYNAME1'
		WHERE keyName = 'KEYNAME2' OR keyName = 'KEYNAME3'`)
	s.NoError(err)
	s.EqualValues(2, result)

	result, err = s.client.ExecuteUpdate(ctx, `DELETE FROM intTable WHERE keyName = 'KEYNAME1'`)
	s.NoError(err)
	s.EqualValues(3, result)
}

func (s *DuckFlightSQLSuite) TestCommandStatementUpdateDDL() {
	ctx := context.Background()

	_, err := s.client.ExecuteUpdate(ctx,
		"CREATE TABLE IF NOT EXISTS test_ddl_via_update (x INTEGER)")
	s.NoError(err)

	// Verify the table exists by querying it.
	info, err := s.client.Execute(ctx, "SELECT * FROM test_ddl_via_update")
	s.NoError(err)
	s.NotEmpty(info.Endpoint)
}

// TestPreparedFlightInfoSchema pins what the Arrow Flight SQL ODBC driver
// (26.0.1, as Excel and Power BI load it) needs from a prepared query: it runs
// every statement prepared, takes the result's columns from the FlightInfo of
// its execution and crashed the application when that held no schema, and
// takes a decimal's digits from the precision and scale keys only.
func (s *DuckFlightSQLSuite) TestPreparedFlightInfoSchema() {
	ctx := context.Background()
	prep, err := s.client.Prepare(ctx, "SELECT CAST(1.5 AS DECIMAL(38,9)) AS d, 'x' AS t")
	s.Require().NoError(err)
	defer func() { _ = prep.Close(ctx) }()

	info, err := prep.Execute(ctx)
	s.Require().NoError(err)
	s.Require().NotEmpty(info.Schema, "FlightInfo of a prepared query has no schema")
	schema, err := flight.DeserializeSchema(info.Schema, s.mem)
	s.Require().NoError(err)
	s.Equal("d: decimal(38, 9), t: utf8", fieldTypes(schema))
	for _, sc := range []*arrow.Schema{schema, prep.DatasetSchema()} {
		fmd := sc.Field(0).Metadata
		md := flightsql.ColumnMetadata{Data: &fmd}
		p, okP := md.Precision()
		sc2, okS := md.Scale()
		s.True(okP && okS)
		s.Equal([2]int32{38, 9}, [2]int32{p, sc2})
	}
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	rdr.Release()

	// ADBC refuses a stream whose schema differs from the FlightInfo's. The
	// probe's subquery would rename the second a to a_1; the stream doesn't.
	for _, query := range []string{
		"SELECT 1 AS a, 2 AS a",
		"SELECT * FROM intTable x JOIN intTable y ON x.id = y.id",
	} {
		dup, err := s.client.Prepare(ctx, query)
		s.Require().NoError(err, query)
		info, err := dup.Execute(ctx)
		s.Require().NoError(err, query)
		s.Require().NotEmpty(info.Schema, query)
		want, err := flight.DeserializeSchema(info.Schema, s.mem)
		s.Require().NoError(err, query)
		rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
		s.Require().NoError(err, query)
		s.Equal(fieldTypes(want), fieldTypes(rdr.Schema()), query)
		s.Equal(fieldTypes(want), fieldTypes(dup.DatasetSchema()), query)
		rdr.Release()
		s.NoError(dup.Close(ctx))
	}

	// After the table changed, the schema is that of the table now.
	s.exec("CREATE TABLE fi_evolve (a INTEGER)")
	defer s.exec("DROP TABLE fi_evolve")
	evolve, err := s.client.Prepare(ctx, "SELECT * FROM fi_evolve")
	s.Require().NoError(err)
	defer func() { _ = evolve.Close(ctx) }()
	s.exec("ALTER TABLE fi_evolve ADD COLUMN b VARCHAR")
	info, err = evolve.Execute(ctx)
	s.Require().NoError(err)
	schema, err = flight.DeserializeSchema(info.Schema, s.mem)
	s.Require().NoError(err)
	s.Equal("a: int32, b: utf8", fieldTypes(schema))

	// A statement that isn't a query has no schema to give, as before.
	upd, err := s.client.Prepare(ctx, "INSERT INTO intTable (keyName) VALUES ('flightinfo')")
	s.Require().NoError(err)
	defer func() { _ = upd.Close(ctx) }()
	s.Nil(upd.DatasetSchema())
}

// fieldTypes lists a schema as "name: type, ...".
func fieldTypes(schema *arrow.Schema) string {
	parts := make([]string, 0, schema.NumFields())
	for _, f := range schema.Fields() {
		parts = append(parts, f.Name+": "+f.Type.String())
	}
	return strings.Join(parts, ", ")
}

// TestSqlInfoCatalogUsage: the ODBC driver turns these into SQL_CATALOG_USAGE
// and SQL_SCHEMA_USAGE, and reports 0 (catalogs not usable in a query) when
// they are missing.
func (s *DuckFlightSQLSuite) TestSqlInfoCatalogUsage() {
	ctx := context.Background()
	info, err := s.client.GetSqlInfo(ctx, []flightsql.SqlInfo{
		flightsql.SqlInfoCatalogsSupportedActions, flightsql.SqlInfoSchemasSupportedActions,
	})
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()
	var got []uint32
	for rdr.Next() {
		names := rdr.RecordBatch().Column(0).(*array.Uint32)
		for i := range names.Len() {
			got = append(got, names.Value(i))
		}
	}
	s.Require().NoError(rdr.Err())
	s.ElementsMatch([]uint32{uint32(flightsql.SqlInfoCatalogsSupportedActions), uint32(flightsql.SqlInfoSchemasSupportedActions)}, got)
}

func (s *DuckFlightSQLSuite) TestCommandPreparedStatementQuery() {
	ctx := context.Background()
	prep, err := s.client.Prepare(ctx, "SELECT * FROM intTable")
	s.NoError(err)
	defer func() { _ = prep.Close(ctx) }()

	info, err := prep.Execute(ctx)
	s.NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	expectedSchema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "keyName", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "value", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "foreignId", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)

	idarr := s.fromJSON(arrow.PrimitiveTypes.Int32, `[1, 2, 3, 4]`)
	defer idarr.Release()
	keyarr := s.fromJSON(arrow.BinaryTypes.String, `["one", "zero", "negative one", null]`)
	defer keyarr.Release()
	valarr := s.fromJSON(arrow.PrimitiveTypes.Int64, `[1, 0, -1, null]`)
	defer valarr.Release()
	foreignarr := s.fromJSON(arrow.PrimitiveTypes.Int64, `[1, 1, 1, null]`)
	defer foreignarr.Release()

	expected := array.NewRecordBatch(expectedSchema, []arrow.Array{idarr, keyarr, valarr, foreignarr}, 4)
	defer expected.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.Truef(array.RecordEqual(expected, rec), "expected: %s\ngot: %s", expected, rec)
	s.False(rdr.Next())
}

func (s *DuckFlightSQLSuite) TestCommandPreparedStatementUpdate() {
	ctx := context.Background()
	stmt, err := s.client.Prepare(ctx, "INSERT INTO intTable (keyName, value) VALUES ('new_value', 999)")
	s.NoError(err)
	defer func() { _ = stmt.Close(ctx) }()

	s.EqualValues(4, s.execCountQuery())
	result, err := stmt.ExecuteUpdate(ctx)
	s.NoError(err)
	s.EqualValues(1, result)
	s.EqualValues(5, s.execCountQuery())
	result, err = s.client.ExecuteUpdate(ctx, "DELETE FROM intTable WHERE keyName = 'new_value'")
	s.NoError(err)
	s.EqualValues(1, result)
	s.EqualValues(4, s.execCountQuery())
}

func (s *DuckFlightSQLSuite) TestCommandPreparedStatementClose() {
	ctx := context.Background()
	prep, err := s.client.Prepare(ctx, "SELECT 1")
	s.NoError(err)

	err = prep.Close(ctx)
	s.NoError(err)

	// Executing after close should fail.
	_, err = prep.Execute(ctx)
	s.Error(err)
}

func (s *DuckFlightSQLSuite) TestCommandPreparedStatementUpdateNoTable() {
	ctx := context.Background()
	// Prepare succeeds (validation is deferred to execution time).
	stmt, err := s.client.Prepare(ctx, "INSERT INTO thisTableDoesNotExist (keyName, value) VALUES ('new_value', 2)")
	s.Require().NoError(err)
	s.Require().NotNil(stmt)
	defer func() { _ = stmt.Close(ctx) }()

	// Execution fails because the table does not exist.
	_, err = stmt.ExecuteUpdate(ctx)
	s.Error(err)
}

// =========================================================================
// M3+: Primary keys (TDD — fail until implemented)
// =========================================================================

func (s *DuckFlightSQLSuite) TestCommandGetPrimaryKeys() {
	ctx := context.Background()
	info, err := s.client.GetPrimaryKeys(ctx, flightsql.TableRef{Table: "intTable"})
	s.NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.NoError(err)
	defer rdr.Release()

	bldr := array.NewRecordBuilder(s.mem, schema_ref.PrimaryKeys)
	defer bldr.Release()
	bldr.Field(0).(*array.StringBuilder).Append("memory")
	bldr.Field(1).(*array.StringBuilder).Append("main")
	bldr.Field(2).(*array.StringBuilder).Append("intTable")
	bldr.Field(3).(*array.StringBuilder).Append("id")
	bldr.Field(4).(*array.Int32Builder).Append(1)
	bldr.Field(5).AppendNull()
	expected := bldr.NewRecordBatch()
	defer expected.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.Truef(array.RecordEqual(expected, rec), "expected: %s\ngot: %s", expected, rec)
	s.False(rdr.Next())
}

// =========================================================================
// M3+: Foreign keys
// =========================================================================

func (s *DuckFlightSQLSuite) setupForeignKeyTables() {
	s.T().Helper()
	s.seedSQL("DROP TABLE IF EXISTS fk_child_table")
	s.seedSQL("DROP TABLE IF EXISTS fk_pk_table")
	s.seedSQL("CREATE TABLE fk_pk_table (id INTEGER PRIMARY KEY, name VARCHAR)")
	s.seedSQL("CREATE TABLE fk_child_table (id INTEGER PRIMARY KEY, parent_id INTEGER REFERENCES fk_pk_table(id))")
}

func (s *DuckFlightSQLSuite) teardownForeignKeyTables() {
	s.T().Helper()
	s.seedSQL("DROP TABLE IF EXISTS fk_child_table")
	s.seedSQL("DROP TABLE IF EXISTS fk_pk_table")
}

func (s *DuckFlightSQLSuite) TestCommandGetImportedKeys() {
	ctx := context.Background()
	s.setupForeignKeyTables()
	defer s.teardownForeignKeyTables()

	info, err := s.client.GetImportedKeys(ctx, flightsql.TableRef{Table: "fk_child_table"})
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	rec.Retain()
	defer rec.Release()

	s.EqualValues(1, rec.NumRows(), "expected exactly 1 imported key row")
	s.Equal("fk_pk_table", rec.Column(2).(*array.String).Value(0))    // pk_table_name
	s.Equal("id", rec.Column(3).(*array.String).Value(0))             // pk_column_name
	s.Equal("fk_child_table", rec.Column(6).(*array.String).Value(0)) // fk_table_name
	s.Equal("parent_id", rec.Column(7).(*array.String).Value(0))      // fk_column_name

	s.False(rdr.Next())
}

func (s *DuckFlightSQLSuite) TestCommandGetExportedKeys() {
	ctx := context.Background()
	s.setupForeignKeyTables()
	defer s.teardownForeignKeyTables()

	info, err := s.client.GetExportedKeys(ctx, flightsql.TableRef{Table: "fk_pk_table"})
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	rec.Retain()
	defer rec.Release()

	s.EqualValues(1, rec.NumRows(), "expected exactly 1 exported key row")
	s.Equal("fk_pk_table", rec.Column(2).(*array.String).Value(0))    // pk_table_name
	s.Equal("id", rec.Column(3).(*array.String).Value(0))             // pk_column_name
	s.Equal("fk_child_table", rec.Column(6).(*array.String).Value(0)) // fk_table_name
	s.Equal("parent_id", rec.Column(7).(*array.String).Value(0))      // fk_column_name

	s.False(rdr.Next())
}

func (s *DuckFlightSQLSuite) TestCommandGetCrossReference() {
	ctx := context.Background()
	s.setupForeignKeyTables()
	defer s.teardownForeignKeyTables()

	info, err := s.client.GetCrossReference(ctx,
		flightsql.TableRef{Table: "fk_pk_table"},
		flightsql.TableRef{Table: "fk_child_table"},
	)
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	rec.Retain()
	defer rec.Release()

	s.EqualValues(1, rec.NumRows())
	s.Equal("fk_pk_table", rec.Column(2).(*array.String).Value(0))
	s.Equal("fk_child_table", rec.Column(6).(*array.String).Value(0))

	s.False(rdr.Next())
}

func (s *DuckFlightSQLSuite) TestCommandGetImportedKeysEmpty() {
	ctx := context.Background()
	// intTable has no foreign keys
	info, err := s.client.GetImportedKeys(ctx, flightsql.TableRef{Table: "intTable"})
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	var total int64
	for rdr.Next() {
		total += rdr.RecordBatch().NumRows()
	}
	s.Equal(int64(0), total, "intTable has no imported keys")
}

// =========================================================================
// M3+: XdbcTypeInfo
// =========================================================================

func (s *DuckFlightSQLSuite) TestCommandGetXdbcTypeInfo() {
	ctx := context.Background()
	info, err := s.client.GetXdbcTypeInfo(ctx, nil)
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	s.True(schema_ref.XdbcTypeInfo.Equal(rdr.Schema()), "schema mismatch: %s", rdr.Schema())

	var total int64
	for rdr.Next() {
		total += rdr.RecordBatch().NumRows()
	}
	s.NoError(rdr.Err())
	s.Greater(total, int64(0), "expected at least one type info row")
}

func (s *DuckFlightSQLSuite) TestCommandGetXdbcTypeInfoFiltered() {
	ctx := context.Background()
	intType := int32(4) // xdbcInteger
	info, err := s.client.GetXdbcTypeInfo(ctx, &intType)
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	var total int64
	for rdr.Next() {
		rec := rdr.RecordBatch()
		dataTypeCol := rec.Column(1).(*array.Int32)
		for i := 0; i < dataTypeCol.Len(); i++ {
			s.EqualValues(4, dataTypeCol.Value(i), "all rows should have data_type=4 (INTEGER)")
		}
		total += rec.NumRows()
	}
	s.NoError(rdr.Err())
	s.Greater(total, int64(0), "expected at least one INTEGER type")
}

// =========================================================================
// M3+: SqlInfo
// =========================================================================

func (s *DuckFlightSQLSuite) TestCommandGetSqlInfo() {
	ctx := context.Background()
	info, err := s.client.GetSqlInfo(ctx, []flightsql.SqlInfo{
		flightsql.SqlInfoFlightSqlServerName,
		flightsql.SqlInfoFlightSqlServerVersion,
		flightsql.SqlInfoFlightSqlServerTransaction,
	})
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	var total int64
	for rdr.Next() {
		total += rdr.RecordBatch().NumRows()
	}
	s.NoError(rdr.Err())
	s.EqualValues(3, total, "expected 3 SqlInfo rows")
}

func (s *DuckFlightSQLSuite) TestCommandGetSqlInfoExtended() {
	ctx := context.Background()
	info, err := s.client.GetSqlInfo(ctx, []flightsql.SqlInfo{
		flightsql.SqlInfoFlightSqlServerCancel,
		flightsql.SqlInfoFlightSqlServerStatementTimeout,
		flightsql.SqlInfoFlightSqlServerTransactionTimeout,
		flightsql.SqlInfoFlightSqlServerBulkIngestion,
		flightsql.SqlInfoFlightSqlServerIngestTransactionsSupported,
	})
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	var total int64
	for rdr.Next() {
		total += rdr.RecordBatch().NumRows()
	}
	s.NoError(rdr.Err())
	s.EqualValues(5, total, "expected 5 extended SqlInfo rows")
}

func (s *DuckFlightSQLSuite) TestCommandGetSqlInfoKeywords() {
	ctx := context.Background()
	info, err := s.client.GetSqlInfo(ctx, []flightsql.SqlInfo{
		flightsql.SqlInfoKeywords,
	})
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.EqualValues(1, rec.NumRows(), "expected 1 row for SqlInfoKeywords")

	// The value column is a dense union; verify it's non-empty by checking
	// the info_name matches SqlInfoKeywords.
	infoNameCol := rec.Column(0).(*array.Uint32)
	s.EqualValues(uint32(flightsql.SqlInfoKeywords), infoNameCol.Value(0))
	s.False(rdr.Next())
}

// =========================================================================
// M7: Transactions (TDD — fail until implemented)
// =========================================================================

func (s *DuckFlightSQLSuite) TestTransactions() {
	ctx := context.Background()
	tx, err := s.client.BeginTransaction(ctx)
	s.Require().NoError(err)
	s.Require().NotNil(tx)
	s.True(tx.ID().IsValid())
	s.NotEmpty(tx.ID())

	info, err := tx.Execute(ctx, "SELECT * FROM intTable")
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)

	toTable := func(r *flight.Reader) arrow.Table {
		defer r.Release()
		recs := make([]arrow.RecordBatch, 0)
		for r.Next() {
			rec := r.RecordBatch()
			rec.Retain()
			defer rec.Release()
			recs = append(recs, rec)
		}
		return array.NewTableFromRecords(r.Schema(), recs)
	}
	tbl := toTable(rdr)
	defer tbl.Release()
	rowCount := tbl.NumRows()

	result, err := tx.ExecuteUpdate(ctx, `INSERT INTO intTable (keyName, value) VALUES
		('KEYNAME1', 1001), ('KEYNAME2', 1002), ('KEYNAME3', 1003)`)
	s.Require().NoError(err)
	s.EqualValues(3, result)

	info, err = tx.Execute(ctx, "SELECT * FROM intTable")
	s.Require().NoError(err)
	rdr, err = s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	tbl = toTable(rdr)
	defer tbl.Release()
	s.EqualValues(rowCount+3, tbl.NumRows())

	s.Require().NoError(tx.Rollback(ctx))
	// Transaction handle is now invalid.
	s.ErrorIs(tx.Commit(ctx), flightsql.ErrInvalidTxn)
	s.ErrorIs(tx.Rollback(ctx), flightsql.ErrInvalidTxn)

	info, err = s.client.Execute(ctx, "SELECT * FROM intTable")
	s.Require().NoError(err)
	rdr, err = s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	tbl = toTable(rdr)
	defer tbl.Release()
	s.EqualValues(rowCount, tbl.NumRows())
}

func (s *DuckFlightSQLSuite) TestTransactionIsolation() {
	ctx := context.Background()

	tx, err := s.client.BeginTransaction(ctx)
	s.Require().NoError(err)

	// Read initial count within transaction.
	s.EqualValues(4, s.execCountQuery())

	// Insert outside the transaction (via seedSQL, bypasses Flight SQL).
	s.seedSQL("INSERT INTO intTable VALUES (100, 'outside_txn', 100, 1)")

	// Within transaction, snapshot should not see the external insert.
	info, err := tx.Execute(ctx, "SELECT COUNT(*) FROM intTable")
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	rec, err := rdr.Read()
	s.Require().NoError(err)
	txnCount := rec.Column(0).(*array.Int64).Value(0)
	rdr.Release()

	// Snapshot isolation: txn should see the original 4 rows, not the inserted one.
	s.EqualValues(4, txnCount, "transaction should not see external inserts (snapshot isolation)")

	err = tx.Commit(ctx)
	s.Require().NoError(err)
}

// =========================================================================
// DuckDB-specific tests
// =========================================================================

func (s *DuckFlightSQLSuite) TestStatementTimeoutReturnsDeadlineExceeded() {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	timeoutBefore := getMetricValue("flightsql_queries_total", map[string]string{"status": "timeout"})

	// Cross-join aggregation blocks in QueryContext and never returns rows,
	// so the server-side timeout always fires there, returning DeadlineExceeded.
	info, err := s.client.Execute(ctx,
		"SELECT count(*) FROM range(100000000) t1, range(100000000) t2")
	if err != nil {
		st, ok := status.FromError(err)
		s.Require().True(ok)
		s.Equal(codes.DeadlineExceeded, st.Code(), "expected DeadlineExceeded, got: %v", err)
		return
	}

	// If Execute succeeds (lazy), the error should occur during DoGet.
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	if err != nil {
		st, ok := status.FromError(err)
		s.Require().True(ok)
		s.Equal(codes.DeadlineExceeded, st.Code(), "expected DeadlineExceeded, got: %v", err)
		return
	}
	defer rdr.Release()

	// Consume all batches — timeout should trigger during iteration.
	for rdr.Next() {
	}
	s.Require().Error(rdr.Err(), "expected timeout error during query execution")

	timeoutAfter := getMetricValue("flightsql_queries_total", map[string]string{"status": "timeout"})
	s.Greater(timeoutAfter, timeoutBefore, "flightsql_queries_total{status=timeout} should increment")
}

func (s *DuckFlightSQLSuite) TestMetricsQueryCountOK() {
	before := getMetricValue("flightsql_queries_total", map[string]string{"status": "ok"})

	ctx := context.Background()
	info, err := s.client.Execute(ctx, "SELECT 1")
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()
	for rdr.Next() {
	}
	s.NoError(rdr.Err())

	after := getMetricValue("flightsql_queries_total", map[string]string{"status": "ok"})
	s.Equal(before+1, after, "flightsql_queries_total{status=ok} should increment by 1")
}

func (s *DuckFlightSQLSuite) TestMetricsBytesStreamed() {
	before := getMetricValue("flightsql_bytes_streamed_total", nil)

	ctx := context.Background()
	info, err := s.client.Execute(ctx, "SELECT * FROM range(1000) t(id)")
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()
	for rdr.Next() {
	}
	s.NoError(rdr.Err())

	after := getMetricValue("flightsql_bytes_streamed_total", nil)
	s.Greater(after, before, "flightsql_bytes_streamed_total should increase after streaming")
}

func (s *DuckFlightSQLSuite) TestGetExecuteSchema() {
	ctx := context.Background()

	schema, err := s.client.GetExecuteSchema(ctx, "SELECT * FROM intTable")
	s.Require().NoError(err)
	s.Require().NotNil(schema)

	parsed, err := flight.DeserializeSchema(schema.GetSchema(), s.mem)
	s.Require().NoError(err)
	s.Equal(4, parsed.NumFields())
	s.Equal("id", parsed.Field(0).Name)
	s.Equal(arrow.PrimitiveTypes.Int32, parsed.Field(0).Type)
	s.Equal("keyName", parsed.Field(1).Name)
	s.Equal(arrow.BinaryTypes.String, parsed.Field(1).Type)
	s.Equal("value", parsed.Field(2).Name)
	s.Equal(arrow.PrimitiveTypes.Int64, parsed.Field(2).Type)
	s.Equal("foreignId", parsed.Field(3).Name)
	s.Equal(arrow.PrimitiveTypes.Int64, parsed.Field(3).Type)
}

// =========================================================================
// Prepared statements with parameters
// =========================================================================

func (s *DuckFlightSQLSuite) TestPreparedStatementQueryWithParams() {
	ctx := context.Background()

	prep, err := s.client.Prepare(ctx, "SELECT * FROM intTable WHERE id = $1")
	s.Require().NoError(err)
	defer func() { s.Require().NoError(prep.Close(ctx)) }()

	// Build a single-row record batch with id=1.
	paramSchema := arrow.NewSchema([]arrow.Field{
		{Name: "1", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	}, nil)
	bldr := array.NewInt32Builder(s.mem)
	defer bldr.Release()
	bldr.Append(1)
	col := bldr.NewArray()
	defer col.Release()
	paramBatch := array.NewRecordBatch(paramSchema, []arrow.Array{col}, 1)
	defer paramBatch.Release()

	prep.SetParameters(paramBatch)
	info, err := prep.Execute(ctx)
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	var rows int64
	for rdr.Next() {
		rec := rdr.RecordBatch()
		rows += rec.NumRows()
		// Verify we got the correct row.
		ids := rec.Column(0).(*array.Int32)
		for i := 0; i < ids.Len(); i++ {
			s.Equal(int32(1), ids.Value(i))
		}
	}
	s.NoError(rdr.Err())
	s.Equal(int64(1), rows)
}

func (s *DuckFlightSQLSuite) TestPreparedStatementUpdateWithParams() {
	ctx := context.Background()

	prep, err := s.client.Prepare(ctx, "INSERT INTO intTable (keyName, value) VALUES ($1, $2)")
	s.Require().NoError(err)
	defer func() { s.Require().NoError(prep.Close(ctx)) }()

	paramSchema := arrow.NewSchema([]arrow.Field{
		{Name: "1", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "2", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	keyBldr := array.NewStringBuilder(s.mem)
	defer keyBldr.Release()
	keyBldr.Append("inserted")
	valBldr := array.NewInt64Builder(s.mem)
	defer valBldr.Release()
	valBldr.Append(42)

	keyCol := keyBldr.NewArray()
	defer keyCol.Release()
	valCol := valBldr.NewArray()
	defer valCol.Release()

	paramBatch := array.NewRecordBatch(paramSchema, []arrow.Array{keyCol, valCol}, 1)
	defer paramBatch.Release()

	prep.SetParameters(paramBatch)
	n, err := prep.ExecuteUpdate(ctx)
	s.Require().NoError(err)
	s.Equal(int64(1), n)

	// Verify row was inserted.
	count := s.execCountQuery()
	s.Equal(int64(5), count) // 4 seeded + 1 inserted
}

func (s *DuckFlightSQLSuite) TestPreparedStatementQueryNoParams() {
	ctx := context.Background()

	prep, err := s.client.Prepare(ctx, "SELECT * FROM intTable ORDER BY id")
	s.Require().NoError(err)
	defer func() { s.Require().NoError(prep.Close(ctx)) }()

	info, err := prep.Execute(ctx)
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	var rows int64
	for rdr.Next() {
		rows += rdr.RecordBatch().NumRows()
	}
	s.NoError(rdr.Err())
	s.Equal(int64(4), rows) // 4 seeded rows
}

func (s *DuckFlightSQLSuite) TestPreparedStatementMultipleParamRows() {
	ctx := context.Background()

	prep, err := s.client.Prepare(ctx, "INSERT INTO intTable (keyName, value) VALUES ($1, $2)")
	s.Require().NoError(err)
	defer func() { s.Require().NoError(prep.Close(ctx)) }()

	paramSchema := arrow.NewSchema([]arrow.Field{
		{Name: "1", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "2", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	keyBldr := array.NewStringBuilder(s.mem)
	defer keyBldr.Release()
	keyBldr.Append("batch1")
	keyBldr.Append("batch2")
	keyBldr.Append("batch3")
	valBldr := array.NewInt64Builder(s.mem)
	defer valBldr.Release()
	valBldr.Append(10)
	valBldr.Append(20)
	valBldr.Append(30)

	keyCol := keyBldr.NewArray()
	defer keyCol.Release()
	valCol := valBldr.NewArray()
	defer valCol.Release()

	paramBatch := array.NewRecordBatch(paramSchema, []arrow.Array{keyCol, valCol}, 3)
	defer paramBatch.Release()

	prep.SetParameters(paramBatch)
	n, err := prep.ExecuteUpdate(ctx)
	s.Require().NoError(err)
	s.Equal(int64(3), n)

	// Verify all rows were inserted.
	count := s.execCountQuery()
	s.Equal(int64(7), count) // 4 seeded + 3 inserted
}

// =========================================================================
// Query cancellation
// =========================================================================

func (s *DuckFlightSQLSuite) TestCancelFlightInfoRunningQuery() {
	ctx := context.Background()

	canceledBefore := getMetricValue("flightsql_queries_total", map[string]string{"status": "canceled"})

	// Start a slow cross-join query.
	info, err := s.client.Execute(ctx, "SELECT count(*) FROM range(100000000) t1, range(100000000) t2")
	s.Require().NoError(err)

	// Start consuming in a goroutine.
	doGetErr := make(chan error, 1)
	go func() {
		rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
		if err != nil {
			doGetErr <- err
			return
		}
		defer rdr.Release()
		for rdr.Next() {
		}
		doGetErr <- rdr.Err()
	}()

	// Give DoGet a moment to start execution.
	time.Sleep(200 * time.Millisecond)

	// Cancel the query.
	result, err := s.client.CancelFlightInfo(ctx, &flight.CancelFlightInfoRequest{Info: info})
	s.Require().NoError(err)
	s.Equal(flight.CancelStatusCancelling, result.Status)

	// DoGet should error.
	err = <-doGetErr
	s.Error(err)

	// Wait briefly for async metric update.
	time.Sleep(100 * time.Millisecond)

	canceledAfter := getMetricValue("flightsql_queries_total", map[string]string{"status": "canceled"})
	s.Greater(canceledAfter, canceledBefore, "flightsql_queries_total{status=canceled} should increment")
}

func (s *DuckFlightSQLSuite) TestCancelFlightInfoPendingQuery() {
	ctx := context.Background()

	// Execute to get FlightInfo but don't DoGet.
	info, err := s.client.Execute(ctx, "SELECT 1")
	s.Require().NoError(err)

	// Cancel before DoGet.
	result, err := s.client.CancelFlightInfo(ctx, &flight.CancelFlightInfoRequest{Info: info})
	s.Require().NoError(err)
	s.Equal(flight.CancelStatusCancelled, result.Status)

	// DoGet should now fail with NotFound.
	_, err = s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().Error(err)
	st, ok := status.FromError(err)
	s.Require().True(ok)
	s.Equal(codes.NotFound, st.Code())
}

func (s *DuckFlightSQLSuite) TestCancelFlightInfoCompletedQuery() {
	ctx := context.Background()

	// Execute a fast query and consume all results.
	info, err := s.client.Execute(ctx, "SELECT 1")
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	for rdr.Next() {
	}
	s.NoError(rdr.Err())
	rdr.Release()

	// Wait for completion to propagate.
	time.Sleep(100 * time.Millisecond)

	// Cancel after completion.
	result, err := s.client.CancelFlightInfo(ctx, &flight.CancelFlightInfoRequest{Info: info})
	s.Require().NoError(err)
	s.Equal(flight.CancelStatusNotCancellable, result.Status)
}

func (s *DuckFlightSQLSuite) TestCancelFlightInfoUnknownHandle() {
	ctx := context.Background()

	// Create a bogus FlightInfo with a valid-looking but unknown ticket.
	handle := []byte("bogus-handle-that-does-not-exist")
	tkt, err := flightsql.CreateStatementQueryTicket(handle)
	s.Require().NoError(err)

	bogusInfo := &flight.FlightInfo{
		Endpoint: []*flight.FlightEndpoint{{
			Ticket: &flight.Ticket{Ticket: tkt},
		}},
	}

	result, err := s.client.CancelFlightInfo(ctx, &flight.CancelFlightInfoRequest{Info: bogusInfo})
	s.Require().NoError(err)
	s.Equal(flight.CancelStatusNotCancellable, result.Status)
}

// =========================================================================
// Polling
// =========================================================================

func (s *DuckFlightSQLSuite) TestPollFlightInfoStatement() {
	ctx := context.Background()

	pollInfo, err := s.client.ExecutePoll(ctx, "SELECT * FROM intTable", nil)
	s.Require().NoError(err)
	s.Require().NotNil(pollInfo)
	s.Require().NotNil(pollInfo.Info)
	s.Nil(pollInfo.FlightDescriptor, "nil descriptor means ready for DoGet")
	s.Require().NotEmpty(pollInfo.Info.Endpoint)

	// Consume results via DoGet.
	rdr, err := s.client.DoGet(ctx, pollInfo.Info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	var total int64
	for rdr.Next() {
		total += rdr.RecordBatch().NumRows()
	}
	s.NoError(rdr.Err())
	s.Equal(int64(4), total)
}

func (s *DuckFlightSQLSuite) TestSqlInfoFlightSqlServerCancel() {
	ctx := context.Background()
	info, err := s.client.GetSqlInfo(ctx, []flightsql.SqlInfo{
		flightsql.SqlInfoFlightSqlServerCancel,
	})
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()

	s.True(rdr.Next())
	rec := rdr.RecordBatch()
	s.EqualValues(1, rec.NumRows())

	// info_name should be SqlInfoFlightSqlServerCancel.
	infoNameCol := rec.Column(0).(*array.Uint32)
	s.EqualValues(uint32(flightsql.SqlInfoFlightSqlServerCancel), infoNameCol.Value(0))

	// The value is a dense union; extract the bool value.
	valueCol := rec.Column(1).(*array.DenseUnion)
	// Type code 1 = bool_value in the SqlInfo union schema.
	boolChild := valueCol.Field(1).(*array.Boolean)
	childIdx := valueCol.ValueOffset(0)
	s.True(boolChild.Value(int(childIdx)), "SqlInfoFlightSqlServerCancel should be true")

	s.False(rdr.Next())
}

// =========================================================================
// Bulk ingestion
// =========================================================================

// buildIngestRecords creates a record batch with columns (id INT32, name VARCHAR)
// containing n rows.
func buildIngestRecords(mem memory.Allocator, n int) arrow.RecordBatch {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	idBldr := array.NewInt32Builder(mem)
	defer idBldr.Release()
	nameBldr := array.NewStringBuilder(mem)
	defer nameBldr.Release()
	for i := range n {
		idBldr.Append(int32(i + 1))
		nameBldr.Append(fmt.Sprintf("row_%d", i+1))
	}
	idCol := idBldr.NewArray()
	defer idCol.Release()
	nameCol := nameBldr.NewArray()
	defer nameCol.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{idCol, nameCol}, int64(n))
	return rec
}

func (s *DuckFlightSQLSuite) TestBulkIngestCreateAndAppend() {
	ctx := context.Background()

	rec := buildIngestRecords(s.mem, 3)
	defer rec.Release()

	rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
	s.Require().NoError(err)
	defer rdr.Release()

	n, err := s.client.ExecuteIngest(ctx, rdr, &flightsql.ExecuteIngestOpts{
		TableDefinitionOptions: &flightsql.TableDefinitionOptions{
			IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
			IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
		},
		Table: "ingest_create_append",
	})
	s.Require().NoError(err)
	s.Equal(int64(3), n)

	// Verify rows.
	info, err := s.client.Execute(ctx, "SELECT count(*) FROM ingest_create_append")
	s.Require().NoError(err)
	reader, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer reader.Release()
	s.True(reader.Next())
	s.Equal(int64(3), reader.RecordBatch().Column(0).(*array.Int64).Value(0))

	// Append more rows.
	rec2 := buildIngestRecords(s.mem, 2)
	defer rec2.Release()
	rdr2, err := array.NewRecordReader(rec2.Schema(), []arrow.RecordBatch{rec2})
	s.Require().NoError(err)
	defer rdr2.Release()

	n, err = s.client.ExecuteIngest(ctx, rdr2, &flightsql.ExecuteIngestOpts{
		TableDefinitionOptions: &flightsql.TableDefinitionOptions{
			IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
			IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
		},
		Table: "ingest_create_append",
	})
	s.Require().NoError(err)
	s.Equal(int64(2), n)

	// Verify total rows.
	info, err = s.client.Execute(ctx, "SELECT count(*) FROM ingest_create_append")
	s.Require().NoError(err)
	reader2, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer reader2.Release()
	s.True(reader2.Next())
	s.Equal(int64(5), reader2.RecordBatch().Column(0).(*array.Int64).Value(0))
}

// TestBulkIngestEmptyStreamCreates: a stream with a schema and no rows
// still creates the table, with the stream's columns.
func (s *DuckFlightSQLSuite) TestBulkIngestEmptyStreamCreates() {
	ctx := context.Background()
	// Dropped again at the end: the GetTables tests list every table.
	defer s.seedSQL(`DROP TABLE IF EXISTS ingest_empty`)
	rec := buildIngestRecords(s.mem, 0)
	defer rec.Release()
	rdr, err := array.NewRecordReader(rec.Schema(), nil)
	s.Require().NoError(err)
	defer rdr.Release()

	n, err := s.client.ExecuteIngest(ctx, rdr, &flightsql.ExecuteIngestOpts{
		TableDefinitionOptions: &flightsql.TableDefinitionOptions{
			IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
			IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
		},
		Table: "ingest_empty",
	})
	s.Require().NoError(err)
	s.Equal(int64(0), n)

	info, err := s.client.Execute(ctx,
		"SELECT string_agg(column_name || ' ' || data_type, ', ' ORDER BY ordinal_position) "+
			"FROM information_schema.columns WHERE table_name = 'ingest_empty'")
	s.Require().NoError(err)
	reader, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer reader.Release()
	s.Require().True(reader.Next())
	s.Equal("id INTEGER, name VARCHAR", reader.RecordBatch().Column(0).ValueStr(0))
}

func (s *DuckFlightSQLSuite) TestBulkIngestReplace() {
	ctx := context.Background()

	// Create initial table with 3 rows.
	rec := buildIngestRecords(s.mem, 3)
	defer rec.Release()
	rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
	s.Require().NoError(err)
	defer rdr.Release()

	_, err = s.client.ExecuteIngest(ctx, rdr, &flightsql.ExecuteIngestOpts{
		TableDefinitionOptions: &flightsql.TableDefinitionOptions{
			IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
			IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
		},
		Table: "ingest_replace",
	})
	s.Require().NoError(err)

	// Replace with 2 rows.
	rec2 := buildIngestRecords(s.mem, 2)
	defer rec2.Release()
	rdr2, err := array.NewRecordReader(rec2.Schema(), []arrow.RecordBatch{rec2})
	s.Require().NoError(err)
	defer rdr2.Release()

	n, err := s.client.ExecuteIngest(ctx, rdr2, &flightsql.ExecuteIngestOpts{
		TableDefinitionOptions: &flightsql.TableDefinitionOptions{
			IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
			IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionReplace,
		},
		Table: "ingest_replace",
	})
	s.Require().NoError(err)
	s.Equal(int64(2), n)

	// Verify only 2 rows remain.
	info, err := s.client.Execute(ctx, "SELECT count(*) FROM ingest_replace")
	s.Require().NoError(err)
	reader, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer reader.Release()
	s.True(reader.Next())
	s.Equal(int64(2), reader.RecordBatch().Column(0).(*array.Int64).Value(0))
}

func (s *DuckFlightSQLSuite) TestBulkIngestFailNoTable() {
	ctx := context.Background()

	rec := buildIngestRecords(s.mem, 1)
	defer rec.Release()
	rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
	s.Require().NoError(err)
	defer rdr.Release()

	_, err = s.client.ExecuteIngest(ctx, rdr, &flightsql.ExecuteIngestOpts{
		TableDefinitionOptions: &flightsql.TableDefinitionOptions{
			IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionFail,
			IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
		},
		Table: "nonexistent_ingest_table",
	})
	s.Require().Error(err)
	st, ok := status.FromError(err)
	s.Require().True(ok)
	s.Equal(codes.NotFound, st.Code())
}

func (s *DuckFlightSQLSuite) TestBulkIngestTransaction() {
	ctx := context.Background()

	// Create the table first.
	err := server.SeedSQL(ctx, "CREATE TABLE ingest_txn (id INTEGER, name VARCHAR)")
	s.Require().NoError(err)

	tx, err := s.client.BeginTransaction(ctx)
	s.Require().NoError(err)

	rec := buildIngestRecords(s.mem, 3)
	defer rec.Release()
	rdr, err := array.NewRecordReader(rec.Schema(), []arrow.RecordBatch{rec})
	s.Require().NoError(err)
	defer rdr.Release()

	n, err := s.client.ExecuteIngest(ctx, rdr, &flightsql.ExecuteIngestOpts{
		TableDefinitionOptions: &flightsql.TableDefinitionOptions{
			IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionFail,
			IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
		},
		Table:         "ingest_txn",
		TransactionId: tx.ID(),
	})
	s.Require().NoError(err)
	s.Equal(int64(3), n)

	// Rollback the transaction.
	s.Require().NoError(tx.Rollback(ctx))

	// Verify no rows remain.
	info, err := s.client.Execute(ctx, "SELECT count(*) FROM ingest_txn")
	s.Require().NoError(err)
	reader, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer reader.Release()
	s.True(reader.Next())
	s.Equal(int64(0), reader.RecordBatch().Column(0).(*array.Int64).Value(0))
}

func (s *DuckFlightSQLSuite) TestBulkIngestMultipleBatches() {
	ctx := context.Background()

	rec1 := buildIngestRecords(s.mem, 3)
	defer rec1.Release()
	rec2 := buildIngestRecords(s.mem, 4)
	defer rec2.Release()

	rdr, err := array.NewRecordReader(rec1.Schema(), []arrow.RecordBatch{rec1, rec2})
	s.Require().NoError(err)
	defer rdr.Release()

	n, err := s.client.ExecuteIngest(ctx, rdr, &flightsql.ExecuteIngestOpts{
		TableDefinitionOptions: &flightsql.TableDefinitionOptions{
			IfNotExist: flightsql.TableDefinitionOptionsTableNotExistOptionCreate,
			IfExists:   flightsql.TableDefinitionOptionsTableExistsOptionAppend,
		},
		Table: "ingest_multi_batch",
	})
	s.Require().NoError(err)
	s.Equal(int64(7), n)

	// Verify all rows arrived.
	info, err := s.client.Execute(ctx, "SELECT count(*) FROM ingest_multi_batch")
	s.Require().NoError(err)
	reader, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer reader.Release()
	s.True(reader.Next())
	s.Equal(int64(7), reader.RecordBatch().Column(0).(*array.Int64).Value(0))
}

// =========================================================================
// Run
// =========================================================================

func TestDuckFlightSQLSuite(t *testing.T) {
	suite.Run(t, new(DuckFlightSQLSuite))
}
