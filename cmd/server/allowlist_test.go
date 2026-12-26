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
