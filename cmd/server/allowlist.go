package main

import (
	"log/slog"
	"os"
	"regexp"

	"github.com/fairtier/duckflight/internal/config"
)

// unexpandedVar is a Kubernetes dependent environment variable reference,
// $(NAME), that was left as it is. Kubernetes does that when NAME is not
// defined, as when the chart's optional warehouse-bucket Secret is missing:
// the entry then reads "s3://$(READ_ONLY_WAREHOUSE_BUCKET)/".
//
// Any name: Kubernetes accepts env names with "-" and "." (and, relaxed,
// nearly any printable character) and leaves every undefined one so. A literal
// "$(" written as the "$$(" escape is dropped too, which fails closed.
var unexpandedVar = regexp.MustCompile(`\$\([^)]+\)`)

// allowlistFromEnv reads a comma-separated allowlist from env and drops every
// entry that still holds an unexpanded $(NAME). Such an entry admits only a
// bucket of that literal name, so it allows nothing that exists, but kept in
// the list it made the startup line an INFO with an allowlist in it where the
// instance in fact reaches no data at all. Dropped, the list is what the
// instance can really open, and an empty one gets the WARN.
func allowlistFromEnv(log *slog.Logger, env string) []string {
	var out []string
	for _, dir := range parseCSV(os.Getenv(env)) {
		if v := unexpandedVar.FindString(dir); v != "" {
			log.Warn(env+" entry names an undefined variable and is dropped (a missing optional Secret?)",
				slog.String("entry", dir), slog.String("variable", v))
			continue
		}
		out = append(out, dir)
	}
	return out
}

// logAllowlists states what each locked-down instance may open, once at
// startup. An allowlist that is unset is empty: the instance opens no file or
// URL but the Iceberg catalog, so with a catalog configured the lake's data
// files are refused. That is the safe outcome of a forgotten setting, but not
// one to be left to infer from failing queries, hence the WARN.
func logAllowlists(log *slog.Logger, cfg *config.Config) {
	if !cfg.Unrestricted {
		logAllowlist(log, cfg, "main", "ALLOWED_DIRECTORIES", cfg.AllowedDirectories)
	}
	if cfg.ReadOnly != nil {
		logAllowlist(log, cfg, "read-only", "READ_ONLY_ALLOWED_DIRECTORIES", cfg.ReadOnly.AllowedDirectories)
	}
}

func logAllowlist(log *slog.Logger, cfg *config.Config, instance, env string, dirs []string) {
	if len(dirs) == 0 && cfg.IcebergEndpoint != "" {
		log.Warn(env+" is unset or empty: the "+instance+" engine may open no file or URL but the Iceberg catalog, "+
			"so every read of a table's data files is refused; set it to the warehouse, e.g. s3://warehouse/",
			slog.String("engine", instance))
		return
	}
	if dirs == nil {
		dirs = []string{}
	}
	log.Info("engine locked down", slog.String("engine", instance), slog.Any("allowed_directories", dirs),
		slog.Bool("catalog_allowed", cfg.IcebergEndpoint != ""))
}
