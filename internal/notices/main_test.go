package main

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestNativeNoticesMatchDuckDB fails a DuckDB bump that did not regenerate
// native.txt. The image build makes the same check, but only runs on a release.
func TestNativeNoticesMatchDuckDB(t *testing.T) {
	version, err := duckDBVersion(t.Context())
	require.NoError(t, err)
	require.NoError(t, checkNative(version))
	require.Equal(t, pinnedDuckDB, version)
}

func TestNativeNoticesCoverEveryComponent(t *testing.T) {
	for _, c := range nativeComponents() {
		require.Contains(t, nativeNotices, "\n"+c.name+"\n")
	}
}

func TestDescribeExtensions(t *testing.T) {
	dir := t.TempDir()
	write := func(name, commit string) {
		footer := make([]byte, 512)
		copy(footer[4*32:], commit)
		path := filepath.Join(dir, "v1", "linux_amd64", name+".duckdb_extension")
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		require.NoError(t, os.WriteFile(path, append([]byte("binary"), footer...), 0o644))
	}
	write("avro", extensionCommits["avro"][:7])
	write("gsheets", "1234567")

	var out bytes.Buffer
	require.NoError(t, describeExtensions(&out, dir))
	require.Contains(t, out.String(), `avro, built from commit "4176191": license texts below`)
	require.Contains(t, out.String(), `gsheets, built from commit "1234567": NOT COVERED`)

	write("httpfs", "0000000")
	err := describeExtensions(&bytes.Buffer{}, dir)
	require.ErrorContains(t, err, `extension httpfs was built from commit "0000000"`)

	require.ErrorContains(t, describeExtensions(&bytes.Buffer{}, t.TempDir()), "no *.duckdb_extension file")
}
