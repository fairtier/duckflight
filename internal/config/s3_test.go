package config

import "testing"

func TestParseS3Endpoint(t *testing.T) {
	cases := []struct {
		endpoint, useSSL string
		host             string
		disableSSL       bool
		wantErr          bool
	}{
		{"s3.example.com", "", "s3.example.com", false, false}, // TLS unless asked otherwise
		{"minio:9000", "false", "minio:9000", true, false},
		{"minio:9000", "0", "minio:9000", true, false},
		{"minio:9000", "true", "minio:9000", false, false},
		{"http://minio:9000", "", "minio:9000", true, false},
		{"http://minio:9000/", "false", "minio:9000", true, false},
		{"HTTPS://s3.example.com", "", "s3.example.com", false, false},
		{"https://s3.example.com", "1", "s3.example.com", false, false},
		{"http://minio:9000", "true", "", false, true},
		{"https://s3.example.com", "false", "", false, true},
		{"ftp://x", "", "", false, true},
		{"minio:9000", "maybe", "", false, true},
	}
	for _, tc := range cases {
		host, disable, err := ParseS3Endpoint(tc.endpoint, tc.useSSL)
		if (err != nil) != tc.wantErr {
			t.Fatalf("ParseS3Endpoint(%q, %q) err = %v, wantErr %v", tc.endpoint, tc.useSSL, err, tc.wantErr)
		}
		if err == nil && (host != tc.host || disable != tc.disableSSL) {
			t.Errorf("ParseS3Endpoint(%q, %q) = %q, %v; want %q, %v", tc.endpoint, tc.useSSL, host, disable, tc.host, tc.disableSSL)
		}
	}
}
