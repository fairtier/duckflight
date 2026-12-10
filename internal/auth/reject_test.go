//go:build duckdb_arrow

package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// These tests pin what a token must not get past, independently of the
// defaults of the jwt and keyfunc libraries. Each case changes one thing about
// a token that is otherwise accepted, and checks the reason as well as the
// rejection, so a case cannot pass because of an unrelated failure.

const rejectTestKeyID = "test-key"

func newRejectTestVerifier(t *testing.T) (*oidcVerifier, *rsa.PrivateKey) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	mux := http.NewServeMux()
	idp := httptest.NewServer(mux)
	t.Cleanup(idp.Close)
	mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"issuer": idp.URL, "jwks_uri": idp.URL + "/jwks.json"})
	})
	// No "alg" on the key: the allowlist in oidc.go has to do the work, not
	// keyfunc's comparison of the key's algorithm with the token's.
	mux.HandleFunc("/jwks.json", func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]any{{
			"kty": "RSA",
			"use": "sig",
			"kid": rejectTestKeyID,
			"n":   base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
			"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
		}}})
	})

	v, err := newOIDCVerifier(t.Context(), idp.URL, "duckflight")
	require.NoError(t, err)
	return v, key
}

func TestOIDCTokenRejection(t *testing.T) {
	v, key := newRejectTestVerifier(t)
	otherKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	publicDER, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	require.NoError(t, err)

	// token returns a token that verifies, unless change alters it.
	token := func(method jwt.SigningMethod, signingKey any, change func(*jwt.Token, *jwt.RegisteredClaims)) string {
		claims := &jwt.RegisteredClaims{
			Issuer:    v.issuer,
			Subject:   "user@example.com",
			Audience:  jwt.ClaimStrings{"duckflight"},
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		}
		tok := jwt.NewWithClaims(method, claims)
		tok.Header["kid"] = rejectTestKeyID
		if change != nil {
			change(tok, claims)
		}
		signed, err := tok.SignedString(signingKey)
		require.NoError(t, err)
		return signed
	}

	subject, err := v.verify(token(jwt.SigningMethodRS256, key, nil))
	require.NoError(t, err)
	require.Equal(t, "user@example.com", subject)

	for _, tc := range []struct {
		name  string
		token string
		want  error
	}{
		{"expired", token(jwt.SigningMethodRS256, key, func(_ *jwt.Token, c *jwt.RegisteredClaims) {
			c.ExpiresAt = jwt.NewNumericDate(time.Now().Add(-time.Minute))
		}), jwt.ErrTokenExpired},
		{"no expiry", token(jwt.SigningMethodRS256, key, func(_ *jwt.Token, c *jwt.RegisteredClaims) {
			c.ExpiresAt = nil
		}), jwt.ErrTokenRequiredClaimMissing},
		{"wrong issuer", token(jwt.SigningMethodRS256, key, func(_ *jwt.Token, c *jwt.RegisteredClaims) {
			c.Issuer = "https://other-issuer.example.com"
		}), jwt.ErrTokenInvalidIssuer},
		{"wrong audience", token(jwt.SigningMethodRS256, key, func(_ *jwt.Token, c *jwt.RegisteredClaims) {
			c.Audience = jwt.ClaimStrings{"other-service"}
		}), jwt.ErrTokenInvalidAudience},
		{"no audience", token(jwt.SigningMethodRS256, key, func(_ *jwt.Token, c *jwt.RegisteredClaims) {
			c.Audience = nil
		}), jwt.ErrTokenRequiredClaimMissing},
		{"alg none", token(jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, nil), jwt.ErrTokenSignatureInvalid},
		{"HMAC keyed with the public key", token(jwt.SigningMethodHS256, publicDER, nil), jwt.ErrTokenSignatureInvalid},
		{"unknown key id", token(jwt.SigningMethodRS256, key, func(tok *jwt.Token, _ *jwt.RegisteredClaims) {
			tok.Header["kid"] = "unknown-key"
		}), jwt.ErrTokenUnverifiable},
		{"known key id, another key", token(jwt.SigningMethodRS256, otherKey, nil), jwt.ErrTokenSignatureInvalid},
		{"no key id, another key", token(jwt.SigningMethodRS256, otherKey, func(tok *jwt.Token, _ *jwt.RegisteredClaims) {
			delete(tok.Header, "kid")
		}), jwt.ErrTokenSignatureInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := v.verify(tc.token)
			require.ErrorIs(t, err, tc.want)

			_, _, err = (&validator{oidc: v}).identify(context.Background(), tc.token)
			require.Equal(t, codes.Unauthenticated, status.Code(err), "got %v", err)
		})
	}
}

func TestLocalJWTRejection(t *testing.T) {
	secret := []byte("test-jwt-secret-key-for-unit-tests")
	l := newLocalJWT(secret, time.Hour)

	token := func(method jwt.SigningMethod, key any, issuer string, ttl time.Duration) string {
		signed, err := jwt.NewWithClaims(method, jwt.RegisteredClaims{
			Issuer:    issuer,
			Subject:   "alice",
			ExpiresAt: jwt.NewNumericDate(time.Now().Add(ttl)),
		}).SignedString(key)
		require.NoError(t, err)
		return signed
	}

	subject, _, err := l.verify(token(jwt.SigningMethodHS256, secret, localJWTIssuer, time.Hour))
	require.NoError(t, err)
	require.Equal(t, "alice", subject)

	for _, tc := range []struct {
		name  string
		token string
		want  error
	}{
		{"expired", token(jwt.SigningMethodHS256, secret, localJWTIssuer, -time.Minute), jwt.ErrTokenExpired},
		{"wrong issuer", token(jwt.SigningMethodHS256, secret, "other", time.Hour), jwt.ErrTokenInvalidIssuer},
		{"another HMAC algorithm", token(jwt.SigningMethodHS512, secret, localJWTIssuer, time.Hour), jwt.ErrTokenUnverifiable},
		{"alg none", token(jwt.SigningMethodNone, jwt.UnsafeAllowNoneSignatureType, localJWTIssuer, time.Hour), jwt.ErrTokenUnverifiable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := l.verify(tc.token)
			require.ErrorIs(t, err, tc.want)

			_, _, err = (&validator{local: l}).identify(context.Background(), tc.token)
			require.Equal(t, codes.Unauthenticated, status.Code(err), "got %v", err)
		})
	}
}
