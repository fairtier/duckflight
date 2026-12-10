package main

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fairtier/duckflight/internal/config"
)

func answering(t *testing.T, calls *atomic.Int32, codes ...int) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := int(calls.Add(1))
		w.WriteHeader(codes[min(n, len(codes))-1])
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func nobody(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.NotFoundHandler())
	srv.Close()
	return srv.URL
}

func TestNotAnswering(t *testing.T) {
	untrusted := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(untrusted.Close)
	var n atomic.Int32
	for name, tc := range map[string]struct {
		url  string
		want bool
	}{
		"nobody there":            {nobody(t), true},
		"unknown name":            {"http://nobody.invalid", true},
		"proxy without a backend": {answering(t, &n, 503), true},
		"wrong credentials":       {answering(t, &n, 401), false},
		"not found":               {answering(t, &n, 404), false},
		"internal error":          {answering(t, &n, 500), false},
		"untrusted certificate":   {untrusted.URL, false},
		"not a URL":               {"http://a b", false},
	} {
		if got := notAnswering(t.Context(), tc.url); got != tc.want {
			t.Errorf("%s: %v, want %v", name, got, tc.want)
		}
	}
}

func TestWaitForServices(t *testing.T) {
	var catalog, issuer atomic.Int32
	cfg := &config.Config{IcebergEndpoint: answering(t, &catalog, 503, 502, 401)}
	waitForServices(t.Context(), cfg, answering(t, &issuer, 200), time.Minute, time.Millisecond)
	if catalog.Load() != 3 || issuer.Load() != 1 {
		t.Errorf("asked the catalog %d and the issuer %d times, want 3 and 1", catalog.Load(), issuer.Load())
	}

	// Somebody who never comes ends the waiting at the limit.
	waitForServices(t.Context(), &config.Config{IcebergOAuth2URI: nobody(t)}, "", 50*time.Millisecond, time.Millisecond)
}
