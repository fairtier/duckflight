package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// pinnedDuckDB is the DuckDB release the pins below belong to. After a DuckDB
// bump, take the extension commits from that release's
// .github/config/extensions/*.cmake, then check what each extension links: its
// CMakeLists.txt, and the strings in the published binary. A library listed in
// an extension's vcpkg.json is not necessarily linked into it. Versions come
// from the binary where it names them (OpenSSL, zlib, liblzma, bzip2, zstd),
// otherwise from versions/baseline.json in microsoft/vcpkg at the commit
// DuckDB's release workflow builds with (vcpkg-commit in Main.yml).
const pinnedDuckDB = "v2.0.1"

// extensionCommits names the source of the extensions the Dockerfile bakes in by
// default. The image step compares them with the commit stamped in each binary.
var extensionCommits = map[string]string{
	"avro":    "4176191c961fe5c0763976b8b869e30ba0e93054",
	"httpfs":  "f71cfdb4bff85b9e15b1f3b842d9aa395aff0167",
	"iceberg": "f979b5b28a044c49c38a26636ac01bc1f7047fa5",
}

type component struct {
	name, usedBy string
	repo, ref    string
	files        []string
}

// headerOnly marks a source file whose license is its first comment.
const headerOnly = "header:"

func nativeComponents() []component {
	const (
		server = "DuckDB"
		avro   = "avro extension"
		httpfs = "httpfs extension"
	)
	list := []component{
		{"DuckDB " + pinnedDuckDB, "server binary and all extensions", "duckdb/duckdb", pinnedDuckDB, []string{"LICENSE"}},
		{"ALP", server, "duckdb/duckdb", pinnedDuckDB, []string{"src/include/duckdb/storage/compression/alp/algorithm/LICENSE"}},
		{"ALP-RD", server, "duckdb/duckdb", pinnedDuckDB, []string{"src/include/duckdb/storage/compression/alprd/algorithm/LICENSE"}},
		// DuckDB's icu extension no longer links ICU; it carries collation and
		// time zone tables generated from CLDR 48, UCD 17.0.0 and the Unicode
		// redistribution of the IANA time zone data. One license covers all three.
		// duckdb-go-bindings links the tpch and tpcds extensions into the
		// library, so their generators are in the server binary.
		{"TPC-H dbgen (DuckDB's tpch extension)", server, "duckdb/duckdb", pinnedDuckDB, []string{"extension/tpch/dbgen/LICENSE"}},
		{"TPC-DS dsdgen (DuckDB's tpcds extension)", server, "duckdb/duckdb", pinnedDuckDB, []string{headerOnly + "extension/tpcds/dsdgen/dsdgen-c/scaling.cpp"}},
		{"Unicode data: CLDR 48, UCD 17.0.0 and time zone data (in DuckDB's icu extension)", server, "unicode-org/cldr", "release-48", []string{"LICENSE"}},
	}
	// Everything DuckDB vendors with a license file, except catch and imdb, which
	// only the test suite uses. A few of these may have been optimized out of a
	// given binary; including the text does no harm.
	for _, name := range []string{
		"brotli", "concurrentqueue", "fast_float", "fastpforlib", "fmt", "fsst", "httplib",
		"hyperloglog", "jaro_winkler", "jemalloc", "lz4", "mbedtls", "miniz",
		"parquet", "pcg", "pdqsort", "re2", "ska_sort", "skiplist", "snappy",
		"tdigest", "thrift", "utf8proc", "vergesort", "yyjson", "zstd",
	} {
		files := []string{"third_party/" + name + "/LICENSE"}
		switch name {
		case "tdigest":
			files = append(files, "third_party/tdigest/NOTICES")
		case "thrift":
			files = []string{"third_party/thrift/thrift/LICENSE"}
		}
		list = append(list, component{name + " (vendored by DuckDB)", server, "duckdb/duckdb", pinnedDuckDB, files})
	}
	list = append(list, []component{
		{"duckdb-avro", avro, "duckdb/duckdb-avro", extensionCommits["avro"], []string{"LICENSE"}},
		{"duckdb-httpfs", httpfs, "duckdb/duckdb-httpfs", extensionCommits["httpfs"], []string{"LICENSE"}},
		{"duckdb-iceberg", "iceberg extension", "duckdb/duckdb-iceberg", extensionCommits["iceberg"], []string{"LICENSE"}},
		// The submodule commit of third_party/avro-c in duckdb-avro.
		{"Apache Avro C (DuckDB fork)", avro, "duckdb/duckdb-avro-c", "aad036b7ad5d1eb183e68162132cf85e3bfba138", []string{"lang/c/LICENSE", "lang/c/NOTICE"}},
		// 2.15 is the first release with src/dtoa.c, whose symbols the binary has.
		{"Jansson 2.15.0", avro, "akheron/jansson", "v2.15.0", []string{"LICENSE"}},
		{"liblzma 5.8.3", avro, "tukaani-project/xz", "v5.8.3", []string{"COPYING", "COPYING.0BSD"}},
		{"Snappy 1.2.2", avro, "google/snappy", "1.2.2", []string{"COPYING"}},
		// A GitHub clone of the upstream repository, which is on GitLab.
		{"bzip2 1.0.8", avro, "libarchive/bzip2", "bzip2-1.0.8", []string{"LICENSE"}},
		{"Zstandard 1.5.7", avro, "facebook/zstd", "v1.5.7", []string{"LICENSE"}},
		{"zlib 1.3.1", avro, "madler/zlib", "v1.3.1", []string{"LICENSE"}},
		{"zlib 1.3.2", httpfs, "madler/zlib", "v1.3.2", []string{"LICENSE"}},
		{"curl 8.21.0", httpfs, "curl/curl", "curl-8_21_0", []string{"COPYING"}},
		{"OpenSSL 3.6.3", httpfs, "openssl/openssl", "openssl-3.6.3", []string{"LICENSE.txt"}},
		{"CRoaring 4.7.1", "iceberg extension", "RoaringBitmap/CRoaring", "v4.7.1", []string{"LICENSE"}},
	}...)
	return list
}

func nativeHeader(version string) string {
	return fmt.Sprintf(`%s
Native libraries, for DuckDB %s
%s

`, separator, version, separator)
}

const nativeIntro = `DuckDB is compiled into the server, and the extensions are separate binaries
from extensions.duckdb.org. Neither ships its license texts, so these were
downloaded from the pinned sources (generated by internal/notices, do not edit).

What could not be verified from the binaries:

- The versions of Snappy and CRoaring, and of curl in httpfs. They come from
  the vcpkg baseline DuckDB's release build uses.
- Code copied into DuckDB, an extension or one of these libraries that is
  credited only in a source comment, without a license file of its own.

Mbed TLS is offered under Apache-2.0 or GPL-2.0-or-later and Zstandard under
BSD-3-Clause or GPL-2.0-only; both are used here under the first. The IANA time
zone data behind the Unicode time zone tables is in the public domain.

The TPC-H and TPC-DS data generators are in the server binary because the
DuckDB library it links includes the tpch and tpcds extensions. Their terms
come from the Transaction Processing Performance Council, not an open source
license; both texts are below.

`

func writeNative(ctx context.Context, w *bytes.Buffer) error {
	version, err := duckDBVersion(ctx)
	if err != nil {
		return err
	}
	if version != pinnedDuckDB {
		return fmt.Errorf("go.mod uses DuckDB %s but the pins in native.go are for %s", version, pinnedDuckDB)
	}
	w.WriteString(nativeHeader(version))
	w.WriteString(nativeIntro)
	for _, c := range nativeComponents() {
		var texts []string
		for _, file := range c.files {
			path, isHeader := strings.CutPrefix(file, headerOnly)
			text, err := fetch(ctx, c.repo, c.ref, path)
			if err != nil {
				return err
			}
			if isHeader {
				_, rest, _ := strings.Cut(text, "/*")
				comment, _, found := strings.Cut(rest, "*/")
				if !found {
					return fmt.Errorf("no leading comment in %s/%s", c.repo, path)
				}
				text = comment
			}
			texts = append(texts, text)
		}
		section(w, c.name, fmt.Sprintf("In: %s. Source: https://github.com/%s at %s", c.usedBy, c.repo, c.ref), texts...)
	}
	return nil
}

func fetch(ctx context.Context, repo, ref, path string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	url := "https://raw.githubusercontent.com/" + repo + "/" + ref + "/" + path
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("%s: %s", url, resp.Status)
	}
	body, err := io.ReadAll(resp.Body)
	return string(body), err
}
