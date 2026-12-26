//go:build duckdb_arrow

package engine

import (
	"strings"
	"testing"

	"github.com/fairtier/duckflight/internal/config"
)

// TestS3SecretUsesTLSByDefault pins that the S3 secret speaks TLS unless the
// configuration asks for plain HTTP: it carries the storage key, and an
// unconditional USE_SSL false once sent it in the clear to every endpoint.
func TestS3SecretUsesTLSByDefault(t *testing.T) {
	for _, tc := range []struct {
		disable bool
		want    string
	}{
		{false, "USE_SSL true"},
		{true, "USE_SSL false"},
	} {
		cfg := &config.Config{
			IcebergEndpoint:  "http://catalog:8181/catalog",
			IcebergWarehouse: "w",
			S3Endpoint:       "s3.example.com",
			S3AccessKey:      "k",
			S3SecretKey:      "s",
			S3DisableSSL:     tc.disable,
		}
		_, boot, _ := bootPlan(cfg, modeUnrestricted)
		var secret string
		for _, b := range boot {
			if b.label == "create s3 secret" {
				secret = b.sql
			}
		}
		if !strings.Contains(secret, tc.want) {
			t.Fatalf("S3DisableSSL=%v: secret does not say %q:\n%s", tc.disable, tc.want, secret)
		}
	}
}
