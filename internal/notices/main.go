// Command notices collects the license texts of everything the published image
// contains besides DuckFlight itself.
//
//	go run ./internal/notices native > native.txt && mv native.txt internal/notices/
//	go run ./internal/notices image [extension dir] > THIRD_PARTY_NOTICES
//
// The two steps differ in what they can read. Go modules are in the module
// cache with their license files, so the Docker build collects those itself and
// they can never go stale. DuckDB and the DuckDB extensions arrive as compiled
// libraries without license files, so "native" downloads the texts from the
// pinned sources in native.go, and the result is committed. A test fails when
// go.mod moves to a DuckDB version native.txt was not generated for.
package main

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
)

//go:embed native.txt
var nativeNotices string

var separator = strings.Repeat("=", 80)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "notices:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, w io.Writer) error {
	// Buffered, so a failure never leaves a truncated file that looks complete.
	var out bytes.Buffer
	var err error
	switch {
	case len(args) == 1 && args[0] == "native":
		err = writeNative(ctx, &out)
	case (len(args) == 1 || len(args) == 2) && args[0] == "image":
		extDir := ""
		if len(args) == 2 {
			extDir = args[1]
		}
		err = writeImage(ctx, &out, extDir)
	default:
		err = fmt.Errorf("usage: notices native | notices image [extension dir]")
	}
	if err != nil {
		return err
	}
	_, err = w.Write(out.Bytes())
	return err
}

// section writes one component: a heading and its license texts.
func section(w *bytes.Buffer, title, origin string, texts ...string) {
	fmt.Fprintf(w, "%s\n%s\n%s\n%s\n", separator, title, origin, separator)
	for _, t := range texts {
		t = strings.ReplaceAll(t, "\r\n", "\n")
		fmt.Fprintf(w, "\n%s\n", strings.Trim(t, "\n"))
	}
	w.WriteByte('\n')
}

func writeImage(ctx context.Context, w *bytes.Buffer, extDir string) error {
	version, err := duckDBVersion(ctx)
	if err != nil {
		return err
	}
	if err := checkNative(version); err != nil {
		return err
	}
	fmt.Fprintf(w, `Third-party software in the DuckFlight image

DuckFlight itself is under the Apache License 2.0; see LICENSE and NOTICE next
to this file. The components below keep their own licenses. Packages of the
Debian base image carry theirs in /usr/share/doc.

`)
	if err := describeExtensions(w, extDir); err != nil {
		return err
	}
	if err := writeGo(ctx, w); err != nil {
		return err
	}
	w.WriteString(nativeNotices)
	return nil
}

// checkNative reports whether the committed native.txt covers this DuckDB.
func checkNative(version string) error {
	if !strings.HasPrefix(nativeNotices, nativeHeader(version)) {
		return fmt.Errorf("native.txt was not generated for DuckDB %s: update the pins in native.go, then run `go run ./internal/notices native`", version)
	}
	return nil
}

// duckDBVersion reads the DuckDB version the same way the Dockerfile does: from
// the manifest in duckdb-go-bindings, the module that ships the libraries.
func duckDBVersion(ctx context.Context) (string, error) {
	dir, err := goCmd(ctx, "list", "-m", "-f", "{{.Dir}}", "github.com/duckdb/duckdb-go-bindings")
	if err != nil {
		return "", err
	}
	data, err := os.ReadFile(filepath.Join(strings.TrimSpace(dir), "duckdb-release.json"))
	if err != nil {
		return "", err
	}
	var release struct {
		DuckDBVersion string `json:"duckdb_version"`
	}
	if err := json.Unmarshal(data, &release); err != nil {
		return "", fmt.Errorf("duckdb-release.json: %w", err)
	}
	if !regexp.MustCompile(`^v\d+\.\d+\.\d+$`).MatchString(release.DuckDBVersion) {
		return "", fmt.Errorf("no plausible duckdb_version in duckdb-release.json: %q", release.DuckDBVersion)
	}
	return release.DuckDBVersion, nil
}

// describeExtensions lists the extension files in the image and says which of
// them native.txt does not cover. An extension added through the Dockerfile's
// build args is marked and reported on stderr, since a downstream image may
// choose to carry its texts elsewhere. A default extension that upstream
// rebuilt from another commit fails: the published image would ship texts for
// the wrong source, and the pins in native.go need updating.
func describeExtensions(w *bytes.Buffer, dir string) error {
	if dir == "" {
		return nil
	}
	files, err := filepath.Glob(filepath.Join(dir, "*", "*", "*.duckdb_extension"))
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("no *.duckdb_extension file under %s/<version>/<platform>/", dir)
	}
	w.WriteString("DuckDB extensions in this image:\n\n")
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		name := strings.TrimSuffix(filepath.Base(f), ".duckdb_extension")
		commit := extensionCommit(data)
		status := "license texts below"
		if pinned := extensionCommits[name]; pinned == "" {
			status = "NOT COVERED: no license texts were collected for it"
			fmt.Fprintf(os.Stderr, "notices: warning: extension %s is not covered by native.txt\n", name)
		} else if commit == "" || !strings.HasPrefix(pinned, commit) {
			return fmt.Errorf("extension %s was built from commit %q but native.go pins %.10s: update the pins, then run `go run ./internal/notices native`", name, commit, pinned)
		}
		fmt.Fprintf(w, "  %s, built from commit %q: %s\n", name, commit, status)
	}
	w.WriteByte('\n')
	return nil
}

// extensionCommit reads the extension version from the footer DuckDB appends to
// an extension file: eight 32-byte fields and a 256-byte signature.
func extensionCommit(data []byte) string {
	const footer, field, versionField = 512, 32, 4
	if len(data) < footer {
		return ""
	}
	f := data[len(data)-footer:][versionField*field:][:field]
	return string(bytes.TrimRight(f, "\x00"))
}

// licenseFile matches the files whose text has to travel with a copy.
var licenseFile = regexp.MustCompile(`(?i)^(licen[cs]e|copying|copyright|notice|patents)([-._].*)?$`)

// imageBuildTags are the tags the Dockerfile builds the server with. They decide
// which modules are linked: with duckdb_use_static_lib, DuckDB's archives are
// passed to the linker by internal/duckdblink and not by a Go module.
const imageBuildTags = "duckdb_arrow,duckdb_use_static_lib"

// writeGo covers the Go standard library and every module with a package linked
// into the server for the platform this runs on.
func writeGo(ctx context.Context, w *bytes.Buffer) error {
	goroot, err := goCmd(ctx, "env", "GOROOT")
	if err != nil {
		return err
	}
	texts, err := licenseTexts(strings.TrimSpace(goroot))
	if err != nil {
		return err
	}
	if len(texts) == 0 {
		return fmt.Errorf("no license file in GOROOT")
	}
	section(w, "Go standard library and runtime "+runtime.Version(), "https://go.dev", texts...)

	list, err := goCmd(ctx, "list", "-deps", "-tags="+imageBuildTags, "-f",
		"{{with .Module}}{{if not .Main}}{{.Path}}\t{{.Version}}\t{{.Dir}}\t{{$.Dir}}{{end}}{{end}}", "./cmd/server")
	if err != nil {
		return err
	}
	type module struct {
		path, version string
		dirs          []string
	}
	var modules []*module
	for line := range strings.Lines(list) {
		f := strings.Split(strings.TrimSpace(line), "\t")
		if len(f) != 4 {
			continue
		}
		i := slices.IndexFunc(modules, func(m *module) bool { return m.path == f[0] })
		if i < 0 {
			i = len(modules)
			modules = append(modules, &module{path: f[0], version: f[1]})
		}
		m := modules[i]
		// A subdirectory can hold vendored code under its own license, so look
		// in every directory from the module root down to the package.
		for dir := f[3]; ; dir = filepath.Dir(dir) {
			if !slices.Contains(m.dirs, dir) {
				m.dirs = append(m.dirs, dir)
			}
			if dir == f[2] || len(dir) <= len(f[2]) {
				break
			}
		}
	}
	slices.SortFunc(modules, func(a, b *module) int { return strings.Compare(a.path, b.path) })
	for _, m := range modules {
		slices.Sort(m.dirs)
		texts, err := licenseTexts(m.dirs...)
		if err != nil {
			return err
		}
		if len(texts) == 0 {
			return fmt.Errorf("no license file in module %s", m.path)
		}
		section(w, m.path+" "+m.version, "Go module", texts...)
	}
	return nil
}

func licenseTexts(dirs ...string) ([]string, error) {
	var texts []string
	for _, dir := range dirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			if e.IsDir() || !licenseFile.MatchString(e.Name()) || filepath.Ext(e.Name()) == ".go" {
				continue
			}
			text, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				return nil, err
			}
			if !slices.Contains(texts, string(text)) {
				texts = append(texts, string(text))
			}
		}
	}
	return texts, nil
}

func goCmd(ctx context.Context, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("go %s: %w", args[0], err)
	}
	return string(out), nil
}
