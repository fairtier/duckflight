package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/fairtier/duckflight/internal/config"
)

// waitForServices returns when the catalog and the identity providers answer.
// The engine needs them to start, and after a reboot they are often later.
// Exiting instead adds Kubernetes' growing back-off to the outage.
//
// Any answer counts, also 401 or 404: the engine then starts or fails with the
// real reason. After limit it goes on as well, so that a wrong host name ends
// in an error and not in endless waiting.
func waitForServices(ctx context.Context, cfg *config.Config, oidcIssuer string, limit, interval time.Duration) {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	for _, s := range []struct{ name, url, path string }{
		{"token endpoint", cfg.IcebergOAuth2URI, ""},
		{"catalog", cfg.IcebergEndpoint, "/v1/config"},
		{"OIDC issuer", oidcIssuer, "/.well-known/openid-configuration"},
	} {
		if s.url == "" {
			continue
		}
		for try := 0; notAnswering(ctx, strings.TrimSuffix(s.url, "/")+s.path) && ctx.Err() == nil; try++ {
			if try%15 == 0 {
				slog.Warn("waiting for a service before starting; not ready until it answers", slog.String("service", s.name))
			}
			select {
			case <-ctx.Done():
			case <-time.After(interval):
			}
		}
	}
}

// notAnswering reports whether nobody is there yet: no connection, no DNS name,
// no answer in time, or a proxy without a backend. Other errors, such as an
// untrusted certificate, are for the engine to report.
func notAnswering(ctx context.Context, url string) bool {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		var netErr *net.OpError
		return errors.As(err, &netErr) || errors.Is(err, context.DeadlineExceeded)
	}
	_ = resp.Body.Close()
	return resp.StatusCode >= http.StatusBadGateway && resp.StatusCode <= http.StatusGatewayTimeout
}
