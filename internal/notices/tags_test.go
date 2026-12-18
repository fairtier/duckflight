package main

import (
	"os"
	"strings"
	"testing"
)

// TestImageBuildTagsMatchDockerfile ties imageBuildTags to the tags the
// Dockerfile builds the server with: they decide which Go modules are linked,
// so a drift would list modules other than the ones that ship.
func TestImageBuildTagsMatchDockerfile(t *testing.T) {
	dockerfile, err := os.ReadFile("../../Dockerfile")
	if err != nil {
		t.Fatal(err)
	}
	want := `go build -tags="` + strings.ReplaceAll(imageBuildTags, ",", " ") + `" -o /duckflight ./cmd/server`
	if !strings.Contains(string(dockerfile), want) {
		t.Errorf("the Dockerfile does not build the server with imageBuildTags (%s): want a line with %q", imageBuildTags, want)
	}
}
