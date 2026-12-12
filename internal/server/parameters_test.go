//go:build duckdb_arrow

package server_test

import (
	"context"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// jdbcClient connects the way the Arrow JDBC driver introduces itself.
func (s *DuckFlightSQLSuite) jdbcClient() *flightsql.Client {
	client, err := flightsql.NewClient(s.server.Addr().String(), nil, nil,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUserAgent("JDBC Flight SQL Driver 20.0.0"))
	s.Require().NoError(err)
	s.T().Cleanup(func() { _ = client.Close() })
	return client
}

// bindJSON binds rows to a prepared statement in the types of schema.
func (s *DuckFlightSQLSuite) bindJSON(prep *flightsql.PreparedStatement, schema *arrow.Schema, rows string) {
	rec, _, err := array.RecordFromJSON(s.mem, schema, strings.NewReader(rows))
	s.Require().NoError(err)
	defer rec.Release()
	prep.SetParameters(rec)
}

func (s *DuckFlightSQLSuite) exec(query string) {
	_, err := s.client.ExecuteUpdate(context.Background(), query)
	s.Require().NoError(err)
}

// queryPrepared returns the single value that prep selects, as text.
func (s *DuckFlightSQLSuite) queryPrepared(prep *flightsql.PreparedStatement) string {
	ctx := context.Background()
	info, err := prep.Execute(ctx)
	s.Require().NoError(err)
	rdr, err := s.client.DoGet(ctx, info.Endpoint[0].Ticket)
	s.Require().NoError(err)
	defer rdr.Release()
	var got []string
	for rdr.Next() {
		for i := range int(rdr.RecordBatch().NumRows()) {
			got = append(got, strings.Clone(rdr.RecordBatch().Column(0).ValueStr(i)))
		}
	}
	s.Require().NoError(rdr.Err())
	return strings.Join(got, ";")
}

func (s *DuckFlightSQLSuite) TestPreparedParameterSchema() {
	ctx := context.Background()
	jdbc := s.jdbcClient()
	s.exec(`CREATE TABLE described (i INTEGER, ub UBIGINT, h HUGEINT, d DECIMAL(10,2), f FLOAT, v VARCHAR,
		dt DATE, tm TIME, ts TIMESTAMP, tz TIMESTAMPTZ, bo BOOLEAN, bl BLOB, u UUID, l INTEGER[])`)
	defer s.exec("DROP TABLE described")

	for _, tc := range []struct {
		query   string
		types   []arrow.DataType
		isQuery bool   // told to the client; the server never claims an update
		dataset string // type of the first column
	}{
		{
			query: "INSERT INTO described VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
			types: []arrow.DataType{
				arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64, &arrow.Decimal128Type{Precision: 10, Scale: 2},
				arrow.PrimitiveTypes.Float64, arrow.BinaryTypes.String, arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Time32ms,
				&arrow.TimestampType{Unit: arrow.Millisecond}, arrow.BinaryTypes.String, arrow.FixedWidthTypes.Boolean,
				arrow.BinaryTypes.Binary, arrow.BinaryTypes.String, arrow.BinaryTypes.String,
			},
		},
		{query: "SELECT i FROM described WHERE i = ?", types: []arrow.DataType{arrow.PrimitiveTypes.Int64}, isQuery: true, dataset: "int32"},
		// The README's form for setInt on a DECIMAL, and why it has the + 0.
		{query: "SELECT i FROM described WHERE d > (CAST(? AS BIGINT) + 0)", types: []arrow.DataType{arrow.PrimitiveTypes.Int64}, isQuery: true, dataset: "int32"},
		// DuckDB 1.5 couldn't tell the type without the + 0; 2.0 can.
		{query: "SELECT i FROM described WHERE d > CAST(? AS BIGINT)", types: []arrow.DataType{arrow.PrimitiveTypes.Int64}, isQuery: true, dataset: "int32"},
		{query: "SELECT ?", types: []arrow.DataType{arrow.BinaryTypes.String}, isQuery: true, dataset: "utf8"},
		// An empty text is no INTEGER, so this one is probed with NULL.
		{query: "SELECT i FROM described WHERE ? IS NULL OR i = ?", types: []arrow.DataType{arrow.BinaryTypes.String, arrow.BinaryTypes.String}, isQuery: true, dataset: "int32"},
		// Can't be probed at all, and is a query nevertheless.
		{query: "EXPLAIN SELECT ?::INTEGER", types: []arrow.DataType{arrow.PrimitiveTypes.Int64}, isQuery: true},
		{query: "SELECT '?'", dataset: "utf8"},
		{query: "SELECT 1; SELECT ?"},
	} {
		prep, err := jdbc.Prepare(ctx, tc.query)
		s.Require().NoError(err, tc.query)
		var types []arrow.DataType
		if prep.ParameterSchema() != nil {
			for _, f := range prep.ParameterSchema().Fields() {
				s.True(f.Nullable, tc.query)
				types = append(types, f.Type)
			}
		}
		s.Equal(tc.types, types, tc.query)
		isUpdate, told := prep.IsUpdate()
		s.Equal(tc.isQuery, told, tc.query)
		s.False(isUpdate, tc.query)
		if tc.dataset == "" {
			s.Nil(prep.DatasetSchema(), tc.query)
		} else if s.NotNil(prep.DatasetSchema(), tc.query) {
			s.Equal(tc.dataset, prep.DatasetSchema().Field(0).Type.String(), tc.query)
		}
		s.NoError(prep.Close(ctx))

		// Every other client gets what it got before parameters were described.
		prep, err = s.client.Prepare(ctx, tc.query)
		s.Require().NoError(err, tc.query)
		s.Nil(prep.ParameterSchema(), tc.query)
		_, told = prep.IsUpdate()
		s.False(told, tc.query)
		s.Equal(tc.types == nil && tc.dataset != "", prep.DatasetSchema() != nil, tc.query)
		s.NoError(prep.Close(ctx))
	}
}

// TestDescribedParametersRoundTrip binds values in the described types, as the
// JDBC driver does.
func (s *DuckFlightSQLSuite) TestDescribedParametersRoundTrip() {
	ctx := context.Background()
	jdbc := s.jdbcClient()
	s.exec("CREATE TABLE bound (i INTEGER, big DECIMAL(38,9), ub UBIGINT, f FLOAT)")
	defer s.exec("DROP TABLE bound")

	ins, err := jdbc.Prepare(ctx, "INSERT INTO bound VALUES (?, ?, ?, ?)")
	s.Require().NoError(err)
	defer func() { _ = ins.Close(ctx) }()
	insert := func(rows string) error {
		s.bindJSON(ins, ins.ParameterSchema(), rows)
		_, err := ins.ExecuteUpdate(ctx)
		return err
	}
	s.Require().NoError(insert(`[
		{"1": 1, "2": "99999999999999999999999999999.999999999", "3": 9223372036854775807, "4": 0.1},
		{"1": 2, "2": "-0.000000001", "3": 0, "4": 3e38},
		{"1": null, "2": null, "3": null, "4": null}]`))

	one := func(query, row string) string {
		prep, err := jdbc.Prepare(ctx, query)
		s.Require().NoError(err)
		defer func() { _ = prep.Close(ctx) }()
		s.bindJSON(prep, prep.ParameterSchema(), row)
		return s.queryPrepared(prep)
	}
	s.Equal("99999999999999999999999999999.999999999;-0.000000001;(null)", one("SELECT big::VARCHAR FROM bound WHERE ?::INTEGER = 1", `[{"1": 1}]`))
	s.Equal("1", one("SELECT i FROM bound WHERE big = ?", `[{"1": "99999999999999999999999999999.999999999"}]`))
	s.Equal("DECIMAL(38,9)", one("SELECT typeof(coalesce(big, ?)) FROM bound LIMIT 1", `[{"1": "0.000000000"}]`))
	s.Equal("INTEGER", one("SELECT typeof(coalesce(?, i)) FROM bound LIMIT 1", `[{"1": 7}]`))
	// Larger than the column's type is legal to compare with.
	s.Equal("1;2", one("SELECT i FROM bound WHERE i < ?", `[{"1": 5000000000}]`))
	s.Equal("1", one("SELECT i FROM bound WHERE f = ?", `[{"1": 0.1}]`))
	// A whole number against a DECIMAL, in the README's form and without its + 0.
	s.Equal("1", one("SELECT i FROM bound WHERE big > (CAST(? AS BIGINT) + 0)", `[{"1": 0}]`))
	s.Equal("1", one("SELECT i FROM bound WHERE big > CAST(? AS BIGINT)", `[{"1": 0}]`))
	s.Equal("1;2", one("SELECT i FROM bound WHERE big > CAST(? AS BIGINT)", `[{"1": -1}]`))

	s.ErrorContains(insert(`[{"1": 5000000000}]`), "out of range")
	s.Equal(codes.InvalidArgument, status.Code(insert(`[{"3": -1}]`)))
	s.Equal(codes.InvalidArgument, status.Code(insert(`[{"4": 1e39}]`)))
	s.Equal("3", one("SELECT count(*) FROM bound WHERE ?::INTEGER = 1", `[{"1": 1}]`), "a refused row was stored")
}
