//go:build duckdb_arrow

package duckflight_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/flight/flightsql"
	"github.com/fairtier/duckflight/internal/auth"
	"github.com/fairtier/duckflight/internal/config"
	duckserver "github.com/fairtier/duckflight/internal/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// TestIcebergReadOnly_BootsAfterGrant is a read-only engine whose catalog
// client the catalog refuses (no grant yet, as on a new machine): the server
// starts anyway, the editor reads and writes the lake, read-only requests
// answer Unavailable; once the catalog lets the client in, the read-only
// engine comes up by itself and serves, with no restart.
//
// The catalog's refusal is a proxy in front of Lakekeeper (which runs without
// authorization here): it answers 403 to every request carrying the read-only
// client's token until "granted", and passes everything else through. The
// proxy also serves the OAuth2 token endpoint the read-only client signs in at.
func (s *IcebergSuite) TestIcebergReadOnly_BootsAfterGrant() {
	target, err := url.Parse(strings.TrimSuffix(s.lake.catalogURL, "/catalog"))
	s.Require().NoError(err)
	upstream := httputil.NewSingleHostReverseProxy(target)
	const roCatalogToken = "read-only-catalog-token"
	var granted, refusals atomic.Int64
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			body, _ := io.ReadAll(r.Body)
			form, _ := url.ParseQuery(string(body))
			client := form.Get("client_id")
			if u, _, ok := r.BasicAuth(); ok {
				client = u
			}
			if client != "ro-id" {
				http.Error(w, "unknown client", http.StatusUnauthorized)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, `{"access_token":"`+roCatalogToken+`","token_type":"bearer","expires_in":3600}`)
			return
		}
		if r.Header.Get("Authorization") == "Bearer "+roCatalogToken && granted.Load() == 0 {
			refusals.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = io.WriteString(w, `{"error":{"message":"Warehouse action can_get_config forbidden","type":"WarehouseActionForbidden","code":403}}`)
			return
		}
		upstream.ServeHTTP(w, r)
	}))
	defer proxy.Close()

	srv, err := duckserver.New(&config.Config{
		MemoryLimit:        "256MB",
		MaxThreads:         2,
		QueryTimeout:       "30s",
		PoolSize:           2,
		IcebergEndpoint:    proxy.URL + "/catalog",
		IcebergWarehouse:   warehouseName,
		IcebergOAuth2URI:   proxy.URL + "/token",
		S3Endpoint:         s.lake.s3Endpoint,
		S3DisableSSL:       true,
		S3AccessKey:        minioUser,
		S3SecretKey:        minioPassword,
		S3Region:           "local-01",
		S3URLStyle:         "path",
		AllowedDirectories: []string{"s3://" + minioBucket + "/"},
		ReadOnly: &config.ReadOnlyConfig{
			PoolSize:            1,
			AllowedDirectories:  []string{"s3://" + minioBucket + "/"},
			IcebergClientID:     "ro-id",
			IcebergClientSecret: "ro-secret",
			RetryInitial:        200 * time.Millisecond,
			RetryMax:            time.Second,
		},
	})
	s.Require().NoError(err, "the server must start while its read-only engine cannot")
	defer func() { _ = srv.Close() }()
	s.Nil(srv.ReadOnlyEngine(), "the read-only engine booted against a catalog that refuses it")
	s.Positive(refusals.Load(), "the catalog was never asked with the read-only client's token")

	authMW, err := auth.Middleware(auth.Config{
		StaticTokens:         []string{rwTestToken},
		ReadOnlyStaticTokens: []string{roTestToken},
	})
	s.Require().NoError(err)
	fs := flight.NewServerWithMiddleware([]flight.ServerMiddleware{*authMW})
	fs.RegisterFlightService(flightsql.NewFlightServer(srv))
	s.Require().NoError(fs.Init("localhost:0"))
	go func() { _ = fs.Serve() }()
	defer fs.Shutdown()
	dial := func(token string) *flightsql.Client {
		c, err := flightsql.NewClient(fs.Addr().String(), nil, nil,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithPerRPCCredentials(staticToken(token)))
		s.Require().NoError(err)
		return c
	}
	rw, ro := dial(rwTestToken), dial(roTestToken)
	defer func() { _ = rw.Close(); _ = ro.Close() }()

	// The editor serves meanwhile, reads and writes included.
	ctx := context.Background()
	for _, q := range []string{"DROP TABLE IF EXISTS lake.default.boot_t", "CREATE TABLE lake.default.boot_t AS SELECT 7 AS i"} {
		_, err := rw.ExecuteUpdate(ctx, q)
		s.Require().NoError(err, q)
	}
	got, err := s.query(rw, "SELECT i FROM lake.default.boot_t")
	s.Require().NoError(err)
	s.Equal("7", got)

	// Read-only requests are refused as retryable, with the reason, never
	// served by the main engine.
	_, err = s.query(ro, "SELECT i FROM lake.default.boot_t")
	s.Require().Error(err)
	s.Equal(codes.Unavailable, status.Code(err), err.Error())
	s.Contains(err.Error(), "read-only engine is not available yet")
	select {
	case <-srv.ReadOnlyReady():
		s.FailNow("ReadOnlyReady closed while the catalog refuses the client")
	default:
	}

	// The grant: the read-only engine comes up by itself.
	granted.Store(1)
	select {
	case <-srv.ReadOnlyReady():
	case <-time.After(60 * time.Second):
		s.FailNow("the read-only engine did not boot after the grant")
	}
	got, err = s.query(ro, "SELECT i FROM lake.default.boot_t")
	s.Require().NoError(err)
	s.Equal("7", got)
	// And it is the read-only engine: writes are refused.
	_, err = s.query(ro, "CREATE TABLE lake.default.boot_ro AS SELECT 1 AS i")
	s.Require().Error(err)
	s.Equal(codes.PermissionDenied, status.Code(err), err.Error())
	// The editor kept serving through it.
	got, err = s.query(rw, "SELECT count(*) FROM lake.default.boot_t")
	s.Require().NoError(err)
	s.Equal("1", got)
	_, err = rw.ExecuteUpdate(ctx, "DROP TABLE lake.default.boot_t")
	s.Require().NoError(err)
}
