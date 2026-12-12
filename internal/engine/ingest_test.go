//go:build duckdb_arrow

package engine

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// queryStrings runs query and returns every row as its values joined by "|".
func queryStrings(t *testing.T, ac *ArrowConn, query string) []string {
	t.Helper()
	rows, err := ac.conn.(driver.QueryerContext).QueryContext(context.Background(), query, nil)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	defer func() { _ = rows.Close() }()
	vals := make([]driver.Value, len(rows.Columns()))
	var out []string
	for rows.Next(vals) == nil {
		strs := make([]string, len(vals))
		for i, v := range vals {
			strs[i] = fmt.Sprint(v)
		}
		out = append(out, strings.Join(strs, "|"))
	}
	return out
}

func acquire(t *testing.T, eng *Engine) *ArrowConn {
	t.Helper()
	ac, err := eng.Pool.Acquire(context.Background())
	if err != nil {
		t.Fatalf("Acquire: %v", err)
	}
	t.Cleanup(func() { eng.Pool.Release(ac) })
	return ac
}

// TestColumnDefsMatchDuckDB: the table ingest creates has the column types
// DuckDB itself gives the Arrow schema — those of CREATE TABLE … AS over the
// Arrow view that ingest used before, which still works here, where the
// default database is DuckDB's own.
func TestColumnDefsMatchDuckDB(t *testing.T) {
	eng := newTestEngine(t)
	ac := acquire(t, eng)
	ctx := context.Background()

	jsonType, err := extensions.NewJSONType(arrow.BinaryTypes.String)
	if err != nil {
		t.Fatal(err)
	}
	fields := []arrow.DataType{
		arrow.FixedWidthTypes.Boolean,
		arrow.PrimitiveTypes.Int8, arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int64,
		arrow.PrimitiveTypes.Uint8, arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Uint32, arrow.PrimitiveTypes.Uint64,
		// No float16: DuckDB reads no Arrow half floats.
		arrow.PrimitiveTypes.Float32, arrow.PrimitiveTypes.Float64,
		&arrow.Decimal128Type{Precision: 38, Scale: 9}, &arrow.Decimal128Type{Precision: 4, Scale: 0},
		arrow.BinaryTypes.String, arrow.BinaryTypes.LargeString, arrow.BinaryTypes.StringView,
		arrow.BinaryTypes.Binary, arrow.BinaryTypes.LargeBinary, &arrow.FixedSizeBinaryType{ByteWidth: 3},
		arrow.FixedWidthTypes.Date32, arrow.FixedWidthTypes.Date64,
		arrow.FixedWidthTypes.Time32s, arrow.FixedWidthTypes.Time32ms,
		arrow.FixedWidthTypes.Time64us, arrow.FixedWidthTypes.Time64ns,
		arrow.FixedWidthTypes.Timestamp_s, arrow.FixedWidthTypes.Timestamp_ms,
		arrow.FixedWidthTypes.Timestamp_us, arrow.FixedWidthTypes.Timestamp_ns,
		&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"},
		&arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "Europe/Prague"},
		arrow.FixedWidthTypes.Duration_us, arrow.FixedWidthTypes.MonthDayNanoInterval,
		arrow.Null,
		arrow.ListOf(arrow.PrimitiveTypes.Int32), arrow.LargeListOf(arrow.BinaryTypes.String),
		arrow.FixedSizeListOf(3, arrow.PrimitiveTypes.Float64),
		arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
			arrow.Field{Name: `odd "name"`, Type: arrow.ListOf(arrow.BinaryTypes.String), Nullable: true},
		),
		arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Float64),
		&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String},
		extensions.NewUUIDType(), jsonType,
	}
	schemaFields := make([]arrow.Field, len(fields))
	for i, typ := range fields {
		schemaFields[i] = arrow.Field{Name: fmt.Sprintf("c%d %s", i, typ), Type: typ, Nullable: true}
	}
	// A column without a name gets the one CREATE TABLE … AS gives it.
	schemaFields[3].Name = ""
	schema := arrow.NewSchema(schemaFields, nil)

	row := nullRow(memory.DefaultAllocator, schema)
	defer row.Release()
	rdr, err := array.NewRecordReader(schema, []arrow.RecordBatch{row})
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Release()
	release, err := ac.Arrow.RegisterView(rdr, "oracle_view")
	if err != nil {
		t.Fatalf("RegisterView: %v", err)
	}
	defer release()
	if _, err := ac.ExecContext(ctx, "CREATE TABLE oracle AS SELECT * FROM oracle_view"); err != nil {
		t.Fatalf("oracle CTAS: %v", err)
	}

	cols, err := ac.ColumnDefs(schema)
	if err != nil {
		t.Fatalf("ColumnDefs: %v", err)
	}
	if _, err := ac.ExecContext(ctx, "CREATE TABLE ingested ("+cols+")"); err != nil {
		t.Fatalf("CREATE TABLE ingested (%s): %v", cols, err)
	}

	describe := "SELECT column_name, column_type FROM (DESCRIBE %s)"
	want := queryStrings(t, ac, fmt.Sprintf(describe, "oracle"))
	got := queryStrings(t, ac, fmt.Sprintf(describe, "ingested"))
	if len(want) != len(fields) {
		t.Fatalf("oracle has %d columns, want %d", len(want), len(fields))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("column %d: got %q, DuckDB makes %q", i, got[i], want[i])
		}
	}
}

func int32Batch(t *testing.T, from, n int, null bool) arrow.RecordBatch {
	t.Helper()
	b := array.NewInt32Builder(memory.DefaultAllocator)
	defer b.Release()
	for i := range n {
		b.Append(int32(from + i))
	}
	if null {
		b.AppendNull()
	}
	col := b.NewArray()
	defer col.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true}}, nil)
	return array.NewRecordBatch(schema, []arrow.Array{col}, int64(col.Len()))
}

func batches(recs ...arrow.RecordBatch) func() (arrow.RecordBatch, error) {
	return func() (arrow.RecordBatch, error) {
		if len(recs) == 0 {
			return nil, nil
		}
		rec := recs[0]
		recs = recs[1:]
		return rec, nil
	}
}

// TestIngestManyRows: batches larger than a DuckDB data chunk and more rows
// than one run of the statement holds all arrive, each once.
func TestIngestManyRows(t *testing.T) {
	eng := newTestEngine(t)
	ac := acquire(t, eng)
	ctx := context.Background()
	if _, err := ac.ExecContext(ctx, "CREATE TABLE many (id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	var recs []arrow.RecordBatch
	total := 0
	for _, n := range []int{1, 70000, 0, 2049, 180000} {
		rec := int32Batch(t, total+1, n, false)
		defer rec.Release()
		recs = append(recs, rec)
		total += n
	}
	n, err := ac.Ingest(ctx, recs[0].Schema(),
		"INSERT INTO many SELECT id FROM "+IngestRows, batches(recs...))
	if err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if n != int64(total) {
		t.Errorf("Ingest returned %d rows, want %d", n, total)
	}
	want := fmt.Sprintf("%d|%d|%d", total, total*(total+1)/2, total)
	if got := queryStrings(t, ac, "SELECT count(*), sum(id), count(DISTINCT id) FROM many"); got[0] != want {
		t.Errorf("count|sum|distinct = %s, want %s", got[0], want)
	}
}

// TestIngestPartialFailure: in autocommit, the rows of runs before the one
// that failed stay, and the count says how many.
func TestIngestPartialFailure(t *testing.T) {
	eng := newTestEngine(t)
	ac := acquire(t, eng)
	ctx := context.Background()
	if _, err := ac.ExecContext(ctx, "CREATE TABLE strict (id INTEGER NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	first := int32Batch(t, 1, IngestFlushRows, false)
	defer first.Release()
	bad := int32Batch(t, IngestFlushRows+1, 10, true)
	defer bad.Release()
	n, err := ac.Ingest(ctx, first.Schema(), "INSERT INTO strict SELECT * FROM "+IngestRows, batches(first, bad))
	if err == nil || !strings.Contains(err.Error(), "NOT NULL") {
		t.Fatalf("Ingest error = %v, want a NOT NULL violation", err)
	}
	if n != IngestFlushRows {
		t.Errorf("Ingest returned %d rows, want %d", n, IngestFlushRows)
	}
	if got := queryStrings(t, ac, "SELECT count(*) FROM strict"); got[0] != fmt.Sprint(IngestFlushRows) {
		t.Errorf("table holds %s rows, want %d", got[0], IngestFlushRows)
	}
}

// TestIngestInTransaction: the rows go through the connection's open
// transaction, and a rollback takes them back.
func TestIngestInTransaction(t *testing.T) {
	eng := newTestEngine(t)
	ac := acquire(t, eng)
	ctx := context.Background()
	for _, q := range []string{"CREATE TABLE txn (id INTEGER)", "BEGIN"} {
		if _, err := ac.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	rec := int32Batch(t, 1, 3, false)
	defer rec.Release()
	if _, err := ac.Ingest(ctx, rec.Schema(), "INSERT INTO txn SELECT * FROM "+IngestRows, batches(rec)); err != nil {
		t.Fatalf("Ingest: %v", err)
	}
	if got := queryStrings(t, ac, "SELECT count(*) FROM txn"); got[0] != "3" {
		t.Errorf("inside the transaction: %s rows, want 3", got[0])
	}
	if _, err := ac.ExecContext(ctx, "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	if got := queryStrings(t, ac, "SELECT count(*) FROM txn"); got[0] != "0" {
		t.Errorf("after rollback: %s rows, want 0", got[0])
	}
}

// TestIngestCanceled: a canceled context stops the ingest and leaves the
// connection usable.
func TestIngestCanceled(t *testing.T) {
	eng := newTestEngine(t)
	ac := acquire(t, eng)
	if _, err := ac.ExecContext(context.Background(), "CREATE TABLE canceled (id INTEGER)"); err != nil {
		t.Fatal(err)
	}
	rec := int32Batch(t, 1, 10, false)
	defer rec.Release()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	n, err := ac.Ingest(ctx, rec.Schema(), "INSERT INTO canceled SELECT * FROM "+IngestRows, batches(rec))
	if err == nil || n != 0 {
		t.Fatalf("Ingest = %d, %v; want 0 and an error", n, err)
	}
	if got := queryStrings(t, ac, "SELECT count(*) FROM canceled"); got[0] != "0" {
		t.Errorf("%s rows written, want 0", got[0])
	}
}

// TestIngestFlushesOnBytes: wide rows are written before IngestFlushRows of
// them have gathered, so the appender's memory, which DuckDB's limit does
// not count, stays near IngestFlushBytes.
func TestIngestFlushesOnBytes(t *testing.T) {
	eng := newTestEngine(t)
	ac := acquire(t, eng)
	ctx := context.Background()
	if _, err := ac.ExecContext(ctx, "CREATE TABLE wide (s VARCHAR NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "s", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
	row := strings.Repeat("x", 64<<10)
	// Three batches of 700 rows × 64 KiB ≈ 44 MiB each: two of them pass
	// IngestFlushBytes long before IngestFlushRows. The last row is null and
	// fails the last run, so only the earlier run stays.
	const perBatch, nBatches = 700, 3
	var recs []arrow.RecordBatch
	for i := range nBatches {
		b := array.NewStringBuilder(memory.DefaultAllocator)
		for range perBatch {
			b.Append(row)
		}
		if i == nBatches-1 {
			b.AppendNull()
		}
		col := b.NewArray()
		b.Release()
		rec := array.NewRecordBatch(schema, []arrow.Array{col}, int64(col.Len()))
		col.Release()
		defer rec.Release()
		recs = append(recs, rec)
	}
	const rows = perBatch * nBatches
	n, err := ac.Ingest(ctx, schema, "INSERT INTO wide SELECT * FROM "+IngestRows, batches(recs...))
	if err == nil {
		t.Fatal("Ingest succeeded, want the NOT NULL violation of the last run")
	}
	if n <= 0 || n >= rows {
		t.Fatalf("Ingest wrote %d rows before failing (%v), want a run flushed on bytes (0 < n < %d)", n, err, rows)
	}
	if got := queryStrings(t, ac, "SELECT count(*) FROM wide"); got[0] != fmt.Sprint(n) {
		t.Errorf("table holds %s rows, Ingest said %d", got[0], n)
	}
}

// TestIngestCanceledWhileRunning: a context that ends while the statement
// runs interrupts it, and the connection stays usable.
func TestIngestCanceledWhileRunning(t *testing.T) {
	eng := newTestEngine(t)
	ac := acquire(t, eng)
	if _, err := ac.ExecContext(context.Background(), "CREATE TABLE slow (id BIGINT)"); err != nil {
		t.Fatal(err)
	}
	rec := int32Batch(t, 1, 10, false)
	defer rec.Release()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := ac.Ingest(ctx, rec.Schema(),
		"INSERT INTO slow SELECT r.range FROM "+IngestRows+", range(10000000000) r", batches(rec))
	if err == nil {
		t.Fatal("Ingest finished, want it interrupted")
	}
	if took := time.Since(start); took > 30*time.Second {
		t.Errorf("interrupt took %s", took)
	}
	if got := queryStrings(t, ac, "SELECT count(*) FROM slow"); got[0] != "0" {
		t.Errorf("%s rows written, want 0", got[0])
	}
}

// TestIngestFlushesOnDictionaryBytes: a dictionary column (a pandas
// categorical) is charged as the values its rows expand to, not as its
// small Arrow buffers, so it can't hold the appender's rows past the cap.
func TestIngestFlushesOnDictionaryBytes(t *testing.T) {
	eng := newTestEngine(t)
	ac := acquire(t, eng)
	ctx := context.Background()
	if _, err := ac.ExecContext(ctx, "CREATE TABLE cat (s VARCHAR NOT NULL)"); err != nil {
		t.Fatal(err)
	}
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	schema := arrow.NewSchema([]arrow.Field{{Name: "s", Type: dictType, Nullable: true}}, nil)
	entry := strings.Repeat("c", 16<<10)
	// Four batches of 2000 rows, every row the one 16 KiB entry: about
	// 31 MiB each once expanded, a few KiB each in Arrow.
	const perBatch, nBatches = 2000, 4
	var recs []arrow.RecordBatch
	for i := range nBatches {
		b := array.NewDictionaryBuilder(memory.DefaultAllocator, dictType).(*array.BinaryDictionaryBuilder)
		for range perBatch {
			if err := b.AppendString(entry); err != nil {
				t.Fatal(err)
			}
		}
		if i == nBatches-1 {
			b.AppendNull()
		}
		col := b.NewArray()
		b.Release()
		rec := array.NewRecordBatch(schema, []arrow.Array{col}, int64(col.Len()))
		col.Release()
		defer rec.Release()
		recs = append(recs, rec)
	}
	n, err := ac.Ingest(ctx, schema, "INSERT INTO cat SELECT * FROM "+IngestRows, batches(recs...))
	if err == nil {
		t.Fatal("Ingest succeeded, want the NOT NULL violation of the last run")
	}
	if n <= 0 {
		t.Fatalf("Ingest wrote no rows before failing (%v): the dictionary slipped past the byte cap", err)
	}
}

// TestExpandedSize: every layout is charged at least the data its values
// hold, whole or sliced, and a bad dictionary index costs no panic.
func TestExpandedSize(t *testing.T) {
	mem := memory.DefaultAllocator
	doc := `"` + strings.Repeat("j", 10<<10) + `"`
	jsonType, err := extensions.NewJSONType(arrow.BinaryTypes.String)
	if err != nil {
		t.Fatal(err)
	}
	jb := array.NewExtensionBuilder(mem, jsonType)
	defer jb.Release()
	sb := jb.StorageBuilder().(*array.StringBuilder)
	for range 3 {
		sb.Append(doc)
	}
	jsonCol := jb.NewArray()
	defer jsonCol.Release()

	strs := array.NewStringBuilder(mem)
	defer strs.Release()
	for range 3 {
		strs.Append(doc)
	}
	strCol := strs.NewArray()
	defer strCol.Release()
	ints := array.NewInt8Builder(mem)
	defer ints.Release()
	ints.AppendValues([]int8{0, 0, 0}, nil)
	typeIDs := ints.NewArray()
	defer typeIDs.Release()
	union, err := array.NewSparseUnionFromArrays(typeIDs.(*array.Int8), []arrow.Array{strCol})
	if err != nil {
		t.Fatal(err)
	}
	defer union.Release()

	for name, col := range map[string]arrow.Array{"json": jsonCol, "sparse union": union} {
		schema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: col.DataType(), Nullable: true}}, nil)
		rec := array.NewRecordBatch(schema, []arrow.Array{col}, int64(col.Len()))
		if got := expandedSize(rec); got < 3*int64(len(doc)) {
			t.Errorf("%s: charged %d bytes for 3 values of %d", name, got, len(doc))
		}
		slice := rec.NewSlice(1, 3)
		if got := expandedSize(slice); got < 2*int64(len(doc)) {
			t.Errorf("%s sliced: charged %d bytes for 2 values of %d", name, got, len(doc))
		}
		slice.Release()
		rec.Release()
	}

	idx := array.NewInt32Builder(mem)
	defer idx.Release()
	idx.AppendValues([]int32{0, 5, -1}, nil)
	indices := idx.NewArray()
	defer indices.Release()
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	bad := array.NewDictionaryArray(dictType, indices, array.NewSlice(strCol, 0, 1))
	defer bad.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: dictType, Nullable: true}}, nil)
	rec := array.NewRecordBatch(schema, []arrow.Array{bad}, 3)
	defer rec.Release()
	_ = expandedSize(rec) // must not panic
}
