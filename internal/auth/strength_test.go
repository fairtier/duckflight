package auth

import (
	"slices"
	"testing"
)

// TestEstimatedBits pins the estimate on the forms operators generate tokens
// in, and on the weak ones the startup warning exists for.
func TestEstimatedBits(t *testing.T) {
	for _, tc := range []struct {
		name  string
		token string
		weak  bool
	}{
		{"empty", "", true},
		{"README placeholder", "my_token", true},
		{"password with every class", "Password123!", true},
		{"24 hex (96 bits)", "0123456789abcdef01234567", true},
		{"31 hex", "0123456789abcdef0123456789abcde", true},
		{"32 hex (openssl rand -hex 16)", "0123456789abcdef0123456789abcdef", false},
		{"32 upper hex", "0123456789ABCDEF0123456789ABCDEF", false},
		{"64 hex (openssl rand -hex 32)", "8f3a" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789ab", false},
		{"39 digits", "123456789012345678901234567890123456789", false},
		{"32 digits", "12345678901234567890123456789012", true},
		{"base64 of 16 bytes", "q83vEjRWeJCrze8SNFZ4kA", false},
		{"base64 of 12 bytes", "q83vEjRWeJCrze8S", true},
		{"uuid", "3f2b9c1e-8a4d-4e6f-9b7a-1c2d3e4f5a6b", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bits := EstimatedBits(tc.token)
			if got := bits < MinSecretBits; got != tc.weak {
				t.Errorf("EstimatedBits(%q) = %.1f; weak = %v, want %v", tc.token, bits, got, tc.weak)
			}
		})
	}
}

// TestWeakStaticTokensPositions: positions are 1-based, so a log line names
// the token as an operator counts the entries of the variable.
func TestWeakStaticTokensPositions(t *testing.T) {
	strong := "0123456789abcdef0123456789abcdef"
	got := WeakStaticTokens([]string{"short", strong, "alsoshort"})
	if !slices.Equal(got, []int{1, 3}) {
		t.Errorf("WeakStaticTokens = %v, want [1 3]", got)
	}
	if got := WeakStaticTokens([]string{strong}); got != nil {
		t.Errorf("WeakStaticTokens(strong) = %v, want none", got)
	}
	if got := WeakStaticTokens(nil); got != nil {
		t.Errorf("WeakStaticTokens(nil) = %v, want none", got)
	}
}

// TestWeakJWTSecret: unset is not weak (a random secret is generated), and
// a secret that passes the 32-byte floor can still be weak.
func TestWeakJWTSecret(t *testing.T) {
	for _, tc := range []struct {
		secret string
		weak   bool
	}{
		{"", false},
		{"dev", true},
		{"12345678901234567890123456789012", true},
		{"0123456789abcdef0123456789abcdef", false},
		{"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", false},
	} {
		if got := WeakJWTSecret([]byte(tc.secret)); got != tc.weak {
			t.Errorf("WeakJWTSecret(%q) = %v, want %v", tc.secret, got, tc.weak)
		}
	}
}
