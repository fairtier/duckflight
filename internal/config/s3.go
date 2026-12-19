package config

import (
	"fmt"
	"strings"
)

// ParseS3Endpoint turns S3_ENDPOINT and S3_USE_SSL into what DuckDB's S3
// secret takes: a bare host[:port] and whether to use TLS.
//
// TLS is the default. An endpoint may name its scheme (http://minio:9000), and
// S3_USE_SSL=false asks for plain HTTP to a bare host; a scheme and an
// S3_USE_SSL that disagree are a configuration error rather than a guess,
// because guessing wrong either sends the key in the clear or fails every
// read.
func ParseS3Endpoint(endpoint, useSSL string) (host string, disableSSL bool, err error) {
	host = endpoint
	scheme := ""
	if s, rest, ok := strings.Cut(endpoint, "://"); ok {
		scheme, host = strings.ToLower(s), rest
	}
	host = strings.TrimSuffix(host, "/")
	switch scheme {
	case "", "https":
	case "http":
		disableSSL = true
	default:
		return "", false, fmt.Errorf("S3_ENDPOINT: unsupported scheme %q (want http or https, or a bare host)", scheme)
	}
	switch strings.ToLower(strings.TrimSpace(useSSL)) {
	case "":
		return host, disableSSL, nil
	case "true", "1":
		if scheme == "http" {
			return "", false, fmt.Errorf("S3_USE_SSL=%s contradicts the http:// scheme of S3_ENDPOINT", useSSL)
		}
		return host, false, nil
	case "false", "0":
		if scheme == "https" {
			return "", false, fmt.Errorf("S3_USE_SSL=%s contradicts the https:// scheme of S3_ENDPOINT", useSSL)
		}
		return host, true, nil
	default:
		return "", false, fmt.Errorf("S3_USE_SSL: %q is not true or false", useSSL)
	}
}
