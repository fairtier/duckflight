package main

import (
	"log/slog"

	"github.com/fairtier/duckflight/internal/config"
)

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
