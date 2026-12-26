package main

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/fairtier/duckflight/internal/config"
)

func TestLogAllowlists(t *testing.T) {
	cases := []struct {
		name string
		cfg  config.Config
		want []string // one substring per line, in order
	}{
		{
			"unset with a catalog",
			config.Config{IcebergEndpoint: "http://c/catalog"},
			[]string{"level=WARN msg=\"ALLOWED_DIRECTORIES is unset or empty: the main engine may open no file or URL but the Iceberg catalog"},
		},
		{
			"set",
			config.Config{IcebergEndpoint: "http://c/catalog", AllowedDirectories: []string{"s3://wh/"}},
			[]string{"level=INFO msg=\"engine locked down\" engine=main allowed_directories=[s3://wh/] catalog_allowed=true"},
		},
		{
			"unset without a catalog",
			config.Config{},
			[]string{"level=INFO msg=\"engine locked down\" engine=main allowed_directories=[] catalog_allowed=false"},
		},
		{"unrestricted", config.Config{Unrestricted: true, IcebergEndpoint: "http://c/catalog"}, nil},
		{"read-only unset", config.Config{
			IcebergEndpoint: "http://c/catalog", AllowedDirectories: []string{"s3://wh/"},
			ReadOnly: &config.ReadOnlyConfig{},
		}, []string{
			"engine=main allowed_directories=[s3://wh/]",
			"level=WARN msg=\"READ_ONLY_ALLOWED_DIRECTORIES is unset or empty: the read-only engine may open no file or URL",
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logAllowlists(slog.New(slog.NewTextHandler(&buf, nil)), &tc.cfg)
			lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
			if buf.Len() == 0 {
				lines = nil
			}
			if len(lines) != len(tc.want) {
				t.Fatalf("logged %d lines, want %d:\n%s", len(lines), len(tc.want), buf.String())
			}
			for i, w := range tc.want {
				if !strings.Contains(lines[i], w) {
					t.Errorf("line %d = %s\nwant it to contain %s", i, lines[i], w)
				}
			}
		})
	}
}

// TestAllowlistFromEnvDropsUnexpanded: the chart's read-only allowlist with
// its optional bucket Secret missing is empty, so the startup line is the
// WARN, not an INFO listing a placeholder.
func TestAllowlistFromEnvDropsUnexpanded(t *testing.T) {
	cases := []struct {
		env      string
		want     []string
		warnings int
	}{
		{"s3://$(READ_ONLY_WAREHOUSE_BUCKET)/", nil, 1},
		{"s3://wh/,s3://$(WAREHOUSE_BUCKET)/", []string{"s3://wh/"}, 1},
		{"s3://wh/, /data/", []string{"s3://wh/", "/data/"}, 0},
		{"s3://$(my-bucket.name)/", nil, 1},
		{"s3://a$b/,s3://$(/,s3://$()/", []string{"s3://a$b/", "s3://$(/", "s3://$()/"}, 0}, // no variable reference
		{"", nil, 0},
	}
	for _, tc := range cases {
		t.Setenv("READ_ONLY_ALLOWED_DIRECTORIES", tc.env)
		var buf bytes.Buffer
		got := allowlistFromEnv(slog.New(slog.NewTextHandler(&buf, nil)), "READ_ONLY_ALLOWED_DIRECTORIES")
		if strings.Join(got, ",") != strings.Join(tc.want, ",") {
			t.Errorf("%q: got %q, want %q", tc.env, got, tc.want)
		}
		if n := strings.Count(buf.String(), "level=WARN"); n != tc.warnings {
			t.Errorf("%q: %d warnings, want %d:\n%s", tc.env, n, tc.warnings, buf.String())
		}
	}

	t.Setenv("READ_ONLY_ALLOWED_DIRECTORIES", "s3://$(READ_ONLY_WAREHOUSE_BUCKET)/")
	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	logAllowlists(log, &config.Config{
		IcebergEndpoint: "http://c/catalog", AllowedDirectories: []string{"s3://wh/"},
		ReadOnly: &config.ReadOnlyConfig{AllowedDirectories: allowlistFromEnv(log, "READ_ONLY_ALLOWED_DIRECTORIES")},
	})
	if !strings.Contains(buf.String(), `level=WARN msg="READ_ONLY_ALLOWED_DIRECTORIES is unset or empty`) ||
		strings.Contains(buf.String(), "engine=read-only allowed_directories") {
		t.Errorf("startup lines for a placeholder-only allowlist:\n%s", buf.String())
	}
}
