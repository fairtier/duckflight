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
// .github/config/extensions/*.cmake and the library versions from each
// extension's vcpkg.json: its overrides and vcpkg_ports first, then
// versions/baseline.json in microsoft/vcpkg at the builtin-baseline commit.
const pinnedDuckDB = "v1.5.6"

// extensionCommits names the source of the extensions the Dockerfile bakes in by
// default. The image step compares them with the commit stamped in each binary.
var extensionCommits = map[string]string{
	"avro":    "f9d590297485f0318f480372c70bdd852826e258",
	"httpfs":  "4bc690dba4496c765777a0269d48fdbaff7cdc11",
	"iceberg": "890b78a9cfae380396b435b033c27cdbdad04e42",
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
		server  = "DuckDB"
		avro    = "avro extension"
		iceberg = "iceberg extension"
		curlTLS = "httpfs and iceberg extensions"
	)
	list := []component{
		{"DuckDB " + pinnedDuckDB, "server binary and all extensions", "duckdb/duckdb", pinnedDuckDB, []string{"LICENSE"}},
		{"ICU", server, "duckdb/duckdb", pinnedDuckDB, []string{"extension/icu/third_party/icu/LICENSE"}},
		{"ALP", server, "duckdb/duckdb", pinnedDuckDB, []string{"src/include/duckdb/storage/compression/alp/algorithm/LICENSE"}},
		{"ALP-RD", server, "duckdb/duckdb", pinnedDuckDB, []string{"src/include/duckdb/storage/compression/alprd/algorithm/LICENSE"}},
	}
	// Everything DuckDB vendors with a license file. A few of these may have
	// been optimized out of a given binary; including the text does no harm.
	for _, name := range []string{
		"brotli", "concurrentqueue", "fast_float", "fastpforlib", "fmt", "fsst", "httplib",
		"hyperloglog", "jaro_winkler", "jemalloc", "libpg_query", "lz4", "mbedtls", "miniz",
		"parquet", "pcg", "pdqsort", "re2", "ska_sort", "skiplist", "snappy", "snowball",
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
		// libpg_query is PostgreSQL's parser, but its license file leaves out
		// PostgreSQL's own copyright.
		{"PostgreSQL parser (in libpg_query)", server, "postgres/postgres", "REL_10_0", []string{"COPYRIGHT"}},
		{"duckdb-avro", avro, "duckdb/duckdb-avro", extensionCommits["avro"], []string{"LICENSE"}},
		{"duckdb-httpfs", "httpfs extension", "duckdb/duckdb-httpfs", extensionCommits["httpfs"], []string{"LICENSE"}},
		{"duckdb-iceberg", iceberg, "duckdb/duckdb-iceberg", extensionCommits["iceberg"], []string{"LICENSE"}},
		{"Apache Avro C (DuckDB fork)", avro, "duckdb/duckdb-avro-c", "8af400279c445a81b8552a7670d8c1ebd92ba34a", []string{"lang/c/LICENSE", "lang/c/NOTICE"}},
		{"Jansson 2.14", avro, "akheron/jansson", "v2.14", []string{"LICENSE"}},
		{"liblzma 5.8.1", avro, "tukaani-project/xz", "v5.8.1", []string{"COPYING", "COPYING.0BSD"}},
		{"Snappy 1.2.2", avro, "google/snappy", "1.2.2", []string{"COPYING"}},
		{"zlib 1.3.1", "avro, httpfs and iceberg extensions", "madler/zlib", "v1.3.1", []string{"LICENSE"}},
		{"curl 8.17.0", curlTLS, "curl/curl", "curl-8_17_0", []string{"COPYING"}},
		{"OpenSSL 3.6.0", curlTLS, "openssl/openssl", "openssl-3.6.0", []string{"LICENSE.txt"}},
		{"CRoaring 4.5.0", iceberg, "RoaringBitmap/CRoaring", "v4.5.0", []string{"LICENSE"}},
		{"AWS SDK for C++ 1.11.702", iceberg, "aws/aws-sdk-cpp", "1.11.702", []string{"LICENSE.txt", "NOTICE.txt"}},
		{"cJSON (vendored by the AWS SDK for C++)", iceberg, "aws/aws-sdk-cpp", "1.11.702", []string{headerOnly + "src/aws-cpp-sdk-core/source/external/cjson/cJSON.cpp"}},
		{"TinyXML-2 (vendored by the AWS SDK for C++)", iceberg, "aws/aws-sdk-cpp", "1.11.702", []string{headerOnly + "src/aws-cpp-sdk-core/source/external/tinyxml2/tinyxml2.cpp"}},
		{"aws-crt-cpp 0.36.0", iceberg, "awslabs/aws-crt-cpp", "v0.36.0", []string{"LICENSE", "NOTICE"}},
		{"aws-c-common 0.12.6", iceberg, "awslabs/aws-c-common", "v0.12.6", []string{"LICENSE", "NOTICE", "THIRD-PARTY-LICENSES.txt"}},
		{"aws-checksums 0.2.7", iceberg, "awslabs/aws-checksums", "v0.2.7", []string{"LICENSE"}},
		{"s2n-tls 1.6.2", iceberg, "aws/s2n-tls", "v1.6.2", []string{"LICENSE", "NOTICE"}},
	}...)
	for _, lib := range [][2]string{
		{"aws-c-auth", "0.9.4"},
		{"aws-c-cal", "0.9.13"},
		{"aws-c-compression", "0.3.1"},
		{"aws-c-event-stream", "0.5.9"},
		{"aws-c-http", "0.10.2"},
		{"aws-c-io", "0.24.0"},
		{"aws-c-mqtt", "0.13.3"},
		{"aws-c-s3", "0.11.3"},
		{"aws-c-sdkutils", "0.2.4"},
	} {
		list = append(list, component{lib[0] + " " + lib[1], iceberg, "awslabs/" + lib[0], "v" + lib[1], []string{"LICENSE", "NOTICE"}})
	}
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

- The version numbers of CRoaring, Jansson, Snappy, s2n-tls and the aws-c-*
  libraries, and of curl in httpfs. They come from the extensions' build
  manifests; httpfs pins no curl version, so it is assumed to match iceberg's.
- Code copied into DuckDB, an extension or one of these libraries that is
  credited only in a source comment, without a license file of its own.

Mbed TLS is offered under Apache-2.0 or GPL-2.0-or-later; it is used here under
Apache-2.0.

DuckDB's TPC-H and TPC-DS generators are not in the server binary, so their
terms are not listed here.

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
