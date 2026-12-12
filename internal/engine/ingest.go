//go:build duckdb_arrow

package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	bindings "github.com/duckdb/duckdb-go-bindings"
	"github.com/duckdb/duckdb-go/v2"
	"github.com/duckdb/duckdb-go/v2/mapping"
)

// IngestRows is the name under which [ArrowConn.Ingest] shows the incoming
// rows to its statement. It is not a catalog object: it exists only inside
// that statement, so it can't collide with a table, another connection's
// ingest, or anything the client created.
const IngestRows = "__ingest_rows"

// errIngestAppender stands in for an appender error DuckDB recorded no
// message for.
var errIngestAppender = errors.New("the ingest appender failed without saying why")

// Ingest runs stmt over Arrow record batches, which stmt reads as the
// relation [IngestRows]: for example
//
//	INSERT INTO t SELECT * FROM __ingest_rows
//
// next returns the batches one by one and (nil, nil) at the end; Ingest
// releases none of them. It returns the number of rows stmt was run over.
//
// The rows go through DuckDB's query appender: DuckDB converts each batch
// with its own Arrow reader and runs stmt in the connection's current
// transaction. Nothing is created in any catalog, so ingest works whatever
// the default database is (an Iceberg catalog refuses views), and inside an
// explicit transaction it writes to no database but stmt's target — DuckDB
// lets a transaction write to only one.
//
// stmt runs once about every [IngestFlushRows] rows or [IngestFlushBytes]
// bytes, whichever comes first, and once more for the rest, so
// a large ingest into an Iceberg table makes a commit per run rather than
// per batch, and the server holds at most that many rows at a time. In
// autocommit each run commits on its own: when a later run fails, the rows
// of earlier ones stay, and the count returned covers only those.
func (ac *ArrowConn) Ingest(ctx context.Context, schema *arrow.Schema, stmt string,
	next func() (arrow.RecordBatch, error),
) (int64, error) {
	if schema.NumFields() == 0 {
		return 0, errors.New("ingest needs at least one column")
	}
	var written int64
	err := duckdb.WithNativeConnection(ac.conn, func(conn mapping.Connection) error {
		in, err := newIngester(conn, schema, stmt)
		if err != nil {
			return err
		}
		defer in.close()
		for {
			rec, err := next()
			if err != nil {
				return err
			}
			if rec == nil {
				break
			}
			if err := in.append(ctx, rec, &written); err != nil {
				return err
			}
		}
		return in.flush(ctx, &written)
	})
	return written, err
}

// IngestFlushBytes caps the bytes [ArrowConn.Ingest] gathers before it runs
// its statement, counted as the rows expand (see expandedSize). DuckDB's
// appender keeps them in memory its memory_limit does not count and can't
// spill, so wide rows must not wait for IngestFlushRows.
const IngestFlushBytes = 64 << 20

// IngestFlushRows is how many rows [ArrowConn.Ingest] gathers before it runs
// its statement. It is kept below DuckDB's own appender flush size (100
// vectors of 2048 rows), so DuckDB never runs the statement unasked and the
// count of rows written stays exact.
const IngestFlushRows = 50 * 2048

// nullRow returns a one-row record of schema whose every value is null.
func nullRow(mem memory.Allocator, schema *arrow.Schema) arrow.RecordBatch {
	cols := make([]arrow.Array, schema.NumFields())
	for i, f := range schema.Fields() {
		cols[i] = array.MakeArrayOfNull(mem, f.Type, 1)
	}
	rec := array.NewRecordBatch(schema, cols, 1)
	for _, c := range cols {
		c.Release()
	}
	return rec
}

// ColumnDefs returns the columns of a table that holds schema's rows as
// DuckDB converts them, for CREATE TABLE: "id" INTEGER, "name" VARCHAR.
// The types are DuckDB's own conversion of the Arrow schema on this
// connection — the one [ArrowConn.Ingest] then applies to the rows — only
// spelled out in SQL. (The query appender runs DML only, so it can't create
// the table itself with CREATE TABLE … AS.)
func (ac *ArrowConn) ColumnDefs(schema *arrow.Schema) (string, error) {
	if schema.NumFields() == 0 {
		return "", errors.New("ingest needs at least one column")
	}
	var defs []string
	err := duckdb.WithNativeConnection(ac.conn, func(conn mapping.Connection) error {
		converted, ed := bindings.SchemaFromArrow(conn, schema)
		defer bindings.DestroyArrowConvertedSchema(&converted)
		if err := takeError(&ed); err != nil {
			return fmt.Errorf("convert ingest schema: %w", err)
		}
		types, err := logicalTypes(conn, converted, schema)
		if err != nil {
			return err
		}
		defer destroyLogicalTypes(types)
		for i, f := range schema.Fields() {
			col := f.Name
			if col == "" {
				// What CREATE TABLE … AS names an unnamed Arrow column.
				col = fmt.Sprintf("v%d", i)
			}
			name, err := typeName(types[i])
			if err != nil {
				return fmt.Errorf("column %s: %w", quoteIdent(col), err)
			}
			defs = append(defs, quoteIdent(col)+" "+name)
		}
		return nil
	})
	return strings.Join(defs, ", "), err
}

// ingester is one query appender with the converted schema its batches
// need. Not safe for concurrent use: it borrows the connection.
type ingester struct {
	conn     mapping.Connection
	schema   bindings.ArrowConvertedSchema
	appender bindings.Appender
	// pending counts rows appended since the statement last ran, and
	// pendingBytes their size once expanded (see expandedSize).
	pending      int64
	pendingBytes int64
}

func newIngester(conn mapping.Connection, schema *arrow.Schema, stmt string) (*ingester, error) {
	in := &ingester{conn: conn}
	var ed bindings.ErrorData
	in.schema, ed = bindings.SchemaFromArrow(conn, schema)
	if err := takeError(&ed); err != nil {
		in.close()
		return nil, fmt.Errorf("convert ingest schema: %w", err)
	}
	types, err := logicalTypes(conn, in.schema, schema)
	if err != nil {
		in.close()
		return nil, err
	}
	defer destroyLogicalTypes(types)
	names := make([]string, schema.NumFields())
	for i, f := range schema.Fields() {
		names[i] = f.Name
	}
	if bindings.AppenderCreateQuery(conn, stmt, types, IngestRows, names, &in.appender) == bindings.StateError {
		err := appenderError(in.appender)
		in.close()
		return nil, err
	}
	return in, nil
}

// logicalTypes returns the DuckDB types converted maps schema to, which it
// does not expose itself: converting a null row yields a chunk that has
// them. The caller destroys them with destroyLogicalTypes.
func logicalTypes(conn mapping.Connection, converted bindings.ArrowConvertedSchema, schema *arrow.Schema,
) ([]bindings.LogicalType, error) {
	probe := nullRow(memory.DefaultAllocator, schema)
	defer probe.Release()
	chunk, ed := bindings.DataChunkFromArrow(conn, probe, converted)
	defer bindings.DestroyDataChunk(&chunk)
	if err := takeError(&ed); err != nil {
		return nil, fmt.Errorf("convert ingest schema: %w", err)
	}
	types := make([]bindings.LogicalType, schema.NumFields())
	for i := range types {
		types[i] = bindings.VectorGetColumnType(bindings.DataChunkGetVector(chunk, bindings.IdxT(i)))
	}
	return types, nil
}

func destroyLogicalTypes(types []bindings.LogicalType) {
	for i := range types {
		bindings.DestroyLogicalType(&types[i])
	}
}

// append hands rec to the appender in slices a DuckDB data chunk can hold,
// running the statement whenever [IngestFlushRows] rows or
// [IngestFlushBytes] bytes have gathered.
func (in *ingester) append(ctx context.Context, rec arrow.RecordBatch, written *int64) error {
	size := int64(duckdb.GetDataChunkCapacity())
	for off := int64(0); off < rec.NumRows(); off += size {
		if err := ctx.Err(); err != nil {
			return err
		}
		slice := rec.NewSlice(off, min(off+size, rec.NumRows()))
		bytes := expandedSize(slice)
		chunk, ed := bindings.DataChunkFromArrow(in.conn, slice, in.schema)
		slice.Release()
		if err := takeError(&ed); err != nil {
			bindings.DestroyDataChunk(&chunk)
			return fmt.Errorf("convert ingest batch: %w", err)
		}
		n := int64(bindings.DataChunkGetSize(chunk))
		state := bindings.AppendDataChunk(in.appender, chunk)
		bindings.DestroyDataChunk(&chunk)
		if state == bindings.StateError {
			return appenderError(in.appender)
		}
		in.pending += n
		in.pendingBytes += bytes
		if in.pending >= IngestFlushRows || in.pendingBytes >= IngestFlushBytes {
			if err := in.flush(ctx, written); err != nil {
				return err
			}
		}
	}
	return nil
}

// flush runs the statement over the rows gathered since it last ran.
func (in *ingester) flush(ctx context.Context, written *int64) error {
	if in.pending == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if in.interruptible(ctx, func() bindings.State { return bindings.AppenderFlush(in.appender) }) == bindings.StateError {
		return errors.Join(ctx.Err(), appenderError(in.appender))
	}
	*written += in.pending
	in.pending, in.pendingBytes = 0, 0
	return nil
}

// interruptible runs fn, interrupting the connection when ctx ends first.
// The interrupt is repeated until fn returns, as duckdb-go does, because
// DuckDB clears it when the statement's transaction begins. fn returning
// at the moment ctx ends can still leave one interrupt behind for the
// connection's next statement.
func (in *ingester) interruptible(ctx context.Context, fn func() bindings.State) bindings.State {
	done := make(chan struct{})
	watched := make(chan struct{})
	go func() {
		defer close(watched)
		select {
		case <-ctx.Done():
		case <-done:
			return
		}
		tick := time.NewTicker(interruptRepeat)
		defer tick.Stop()
		for {
			bindings.Interrupt(in.conn)
			select {
			case <-done:
				return
			case <-tick.C:
			}
		}
	}()
	// Deferred, so a panic in fn still stops the goroutine interrupting.
	defer func() {
		close(done)
		<-watched
	}()
	return fn()
}

const interruptRepeat = 500 * time.Millisecond

// close destroys the appender without running the statement over what is
// left in it: destroying an appender flushes it, so it is cleared first.
func (in *ingester) close() {
	if in.appender.Ptr != nil {
		_ = bindings.AppenderClear(in.appender)
		_ = bindings.AppenderDestroy(&in.appender)
	}
	bindings.DestroyArrowConvertedSchema(&in.schema)
}

// takeError destroys ed and returns its error as a [duckdb.Error], the type
// the driver's own calls return, so callers can tell its kind.
func takeError(ed *bindings.ErrorData) error {
	defer bindings.DestroyErrorData(ed)
	if !bindings.ErrorDataHasError(*ed) {
		return nil
	}
	return &duckdb.Error{
		Type: duckdb.ErrorType(bindings.ErrorDataErrorType(*ed)),
		Msg:  bindings.ErrorDataMessage(*ed),
	}
}

// appenderError returns the error DuckDB recorded on the appender.
func appenderError(a bindings.Appender) error {
	if a.Ptr != nil {
		ed := bindings.AppenderErrorData(a)
		if err := takeError(&ed); err != nil {
			return err
		}
	}
	return errIngestAppender
}

// valueOverhead is what DuckDB spends on a value before its data: a VARCHAR
// is a 16-byte string_t, and the vectors carry validity besides.
const valueOverhead = 16

// expandedSize estimates the memory rec takes once DuckDB holds it, value
// by value. Arrow's own buffer sizes would undercount it badly: a dictionary
// (a pandas categorical) or a run-end encoded column stores a value once for
// many rows, and string views can share their data, but the appender keeps
// every row's value in full.
func expandedSize(rec arrow.RecordBatch) int64 {
	var total int64
	for _, col := range rec.Columns() {
		for i := range col.Len() {
			total += valueOverhead + valueSize(col, i)
		}
	}
	return total
}

// valueSize is the data of the value at i, not counting valueOverhead.
func valueSize(a arrow.Array, i int) int64 {
	if a.IsNull(i) {
		return 0
	}
	switch a := a.(type) {
	case array.ExtensionArray: // JSON, UUID, opaque, geoarrow …
		return valueSize(a.Storage(), i)
	case *array.Dictionary:
		// Bounds-checked: the indices come from the client, and DuckDB's
		// reader is the one to refuse a bad one, not a Go panic here.
		idx := a.GetValueIndex(i)
		if idx < 0 || idx >= a.Dictionary().Len() {
			return valueOverhead
		}
		return valueSize(a.Dictionary(), idx)
	case *array.SparseUnion:
		return valueSize(a.Field(a.ChildID(i)), i)
	case *array.DenseUnion:
		return valueSize(a.Field(a.ChildID(i)), int(a.ValueOffset(i)))
	case *array.RunEndEncoded:
		return valueSize(a.Values(), a.GetPhysicalIndex(i))
	case array.StringLike:
		return int64(a.ValueLen(i))
	case *array.Binary:
		return int64(a.ValueLen(i))
	case *array.LargeBinary:
		return int64(a.ValueLen(i))
	case *array.BinaryView:
		return int64(a.ValueLen(i))
	case array.ListLike:
		start, end := a.ValueOffsets(i)
		var n int64
		for j := start; j < end; j++ {
			n += valueOverhead + valueSize(a.ListValues(), int(j))
		}
		return n
	case *array.Struct:
		var n int64
		for f := range a.NumField() {
			n += valueOverhead + valueSize(a.Field(f), i)
		}
		return n
	}
	if fw, ok := a.DataType().(arrow.FixedWidthDataType); ok {
		return int64(max(fw.BitWidth()/8, 1))
	}
	return valueOverhead
}
