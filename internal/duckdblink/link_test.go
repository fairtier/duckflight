package duckdblink

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// excluded are the extensions the image leaves out.
var excluded = []string{"tpch", "tpcds"}

// TestLoaderIsUpstreamWithoutTPC fails when upstream's loader changes, for
// every platform the image is built for: a DuckDB bump that adds, removes or
// renames an extension must update loader/static_extension_loader.c (and
// check the new extension's license) instead of silently dropping it.
func TestLoaderIsUpstreamWithoutTPC(t *testing.T) {
	ours, err := os.ReadFile(filepath.Join("loader", "static_extension_loader.c"))
	if err != nil {
		t.Fatal(err)
	}
	for _, platform := range []string{"linux-amd64", "linux-arm64"} {
		t.Run(platform, func(t *testing.T) {
			upstream, err := os.ReadFile(filepath.Join(moduleDir(t, "go.duckdb.org/libduckdb/"+platform), "static_extension_loader.c"))
			if err != nil {
				t.Fatal(err)
			}
			var want []string
			removed := map[string]int{}
			for line := range strings.Lines(string(upstream)) {
				if name, ok := excludedIn(line); ok {
					removed[name]++
					continue
				}
				want = append(want, line)
			}
			for _, name := range excluded {
				// One declaration and one registration each.
				if removed[name] != 2 {
					t.Errorf("upstream's loader has %d lines naming %s, want 2: look at it before relying on this check", removed[name], name)
				}
			}
			if got := string(ours); got != strings.Join(want, "") {
				t.Errorf("loader/static_extension_loader.c is not upstream's without %v.\nupstream (%s):\n%s\nours:\n%s", excluded, platform, upstream, got)
			}
		})
	}
}

// TestLoaderNamesNoExcluded guards the loader itself, independent of upstream.
func TestLoaderNamesNoExcluded(t *testing.T) {
	ours, err := os.ReadFile(filepath.Join("loader", "static_extension_loader.c"))
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.Lines(string(ours)) {
		if name, ok := excludedIn(line); ok {
			t.Errorf("loader registers %s: %q", name, line)
		}
	}
}

func excludedIn(line string) (string, bool) {
	for _, name := range excluded {
		if strings.Contains(line, "duckdb_extension_"+name+"_describe") {
			return name, true
		}
	}
	return "", false
}

func moduleDir(t *testing.T, path string) string {
	t.Helper()
	// Not `go list -m`: it reports no directory for a module not yet downloaded.
	out, err := exec.CommandContext(t.Context(), "go", "mod", "download", "-json", path).Output()
	if err != nil {
		t.Fatalf("go mod download %s: %v", path, err)
	}
	var m struct{ Dir string }
	if err := json.Unmarshal(out, &m); err != nil {
		t.Fatal(err)
	}
	if m.Dir == "" {
		t.Fatalf("go mod download %s reported no directory", path)
	}
	return m.Dir
}
