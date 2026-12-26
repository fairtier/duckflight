//go:build duckdb_arrow

package engine

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/fairtier/duckflight/internal/config"
)

// writeNaNParquet writes one row group holding 1, 2, NaN, 3 the way pyarrow
// does, which is how dlt and pyiceberg write our tables: min/max statistics
// that leave NaN out, and no nan_count.
func writeNaNParquet(t *testing.T, dir string) string {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Float64}}, nil)
	b := array.NewFloat64Builder(memory.DefaultAllocator)
	defer b.Release()
	b.AppendValues([]float64{1, 2, math.NaN(), 3}, nil)
	col := b.NewArray()
	defer col.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{col}, 4)
	defer rec.Release()

	path := filepath.Join(dir, "nan.parquet")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w, err := pqarrow.NewFileWriter(schema, f,
		parquet.NewWriterProperties(parquet.WithStats(true)), pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Write(rec); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestParquetNaNOutsideStatistics is the regression test for DuckDB 2.0
// skipping NaN rows: it trusts a Parquet file's min/max to bound every DOUBLE
// unless the file carries a nan_count, so every filter below found nothing.
// Both instances must read the file the same way.
func TestParquetNaNOutsideStatistics(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	path := writeNaNParquet(t, dir)

	check := func(t *testing.T, eng *Engine) {
		t.Helper()
		ac, err := eng.Pool.Acquire(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer eng.Pool.Release(ac)

		// The file must really be the case under test: statistics that
		// exclude the NaN. If the writer starts recording it, this test
		// would pass without the setting.
		stats, err := queryOne(ctx, ac, "SELECT stats_max_value FROM parquet_metadata("+quoteLiteral(path)+")")
		if err != nil {
			t.Fatal(err)
		}
		if stats != "3.0" {
			t.Fatalf("stats_max_value = %q, want 3.0: the file no longer leaves NaN out of its statistics", stats)
		}

		for _, where := range []string{"isnan(x)", "x = 'NaN'::DOUBLE", "x > 100"} {
			got, err := queryOne(ctx, ac, "SELECT count(*) FROM read_parquet("+quoteLiteral(path)+") WHERE "+where)
			if err != nil {
				t.Fatalf("%s: %v", where, err)
			}
			if got != "1" {
				t.Errorf("WHERE %s: %s rows, want the NaN row", where, got)
			}
		}
	}

	t.Run("main", func(t *testing.T) {
		eng, err := NewEngine(&config.Config{MemoryLimit: "256MB", MaxThreads: 1, PoolSize: 1, AllowedDirectories: []string{dir + "/"}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = eng.Close() }()
		check(t, eng)
	})
	t.Run("read-only", func(t *testing.T) {
		check(t, newReadOnlyTestEngine(t, &config.ReadOnlyConfig{
			MemoryLimit:        "128MB",
			AllowedDirectories: []string{dir + "/"},
		}, ""))
	})
}
