//go:build duckdb_arrow

package auth

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TestMiddlewareFailsClosed pins that a server with no auth backend does not
// start open by accident: a missing or empty Secret used to give a server
// that let every network peer run any SQL, with a log line as the only sign.
func TestMiddlewareFailsClosed(t *testing.T) {
	if _, err := Middleware(Config{}); !errors.Is(err, ErrNoBackend) {
		t.Fatalf("no backend and not disabled: err = %v, want ErrNoBackend", err)
	}
	if _, err := Middleware(Config{Disabled: true, StaticTokens: []string{"t"}}); err == nil {
		t.Fatal("AUTH_DISABLED together with a backend must be refused")
	}
	if _, err := Middleware(Config{Disabled: true, ReadOnlyStaticTokens: []string{"t"}}); err == nil {
		t.Fatal("AUTH_DISABLED together with read-only tokens must be refused")
	}
	mw, err := Middleware(Config{Disabled: true})
	if err != nil || mw == nil {
		t.Fatalf("explicitly disabled: mw = %v, err = %v", mw, err)
	}
}

// TestAnonymousReadOnlyHeader pins that a server without auth still honors
// the read-only header. It used to be ignored, so a caller that asked for a
// read-only session was served read-write.
func TestAnonymousReadOnlyHeader(t *testing.T) {
	mw, err := Middleware(Config{Disabled: true})
	if err != nil {
		t.Fatal(err)
	}
	call := func(md metadata.MD) (readOnly, authenticated bool, err error) {
		ctx := metadata.NewIncomingContext(context.Background(), md)
		_, err = mw.Unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/arrow.flight.protocol.FlightService/GetFlightInfo"},
			func(ctx context.Context, _ any) (any, error) {
				readOnly = ReadOnlyFromContext(ctx)
				_, authenticated = IdentityFromContext(ctx)
				return nil, nil
			})
		return readOnly, authenticated, err
	}

	if ro, authn, err := call(metadata.Pairs(ReadOnlyHeader, "true")); err != nil || !ro || authn {
		t.Fatalf("header true: readOnly=%v authenticated=%v err=%v; want read-only and unauthenticated", ro, authn, err)
	}
	if ro, _, err := call(metadata.MD{}); err != nil || ro {
		t.Fatalf("no header: readOnly=%v err=%v; want read-write", ro, err)
	}
	if _, _, err := call(metadata.Pairs(ReadOnlyHeader, "yes")); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("malformed header: err = %v, want InvalidArgument", err)
	}
}

// TestLocalJWTOfRemovedUser pins that a handshake-issued token stops working
// once its user is no longer in AUTH_USERS, instead of living out its TTL.
func TestLocalJWTOfRemovedUser(t *testing.T) {
	secret := []byte(strings.Repeat("k", 32))
	issuer := newLocalJWT(secret, time.Hour)
	bobs, err := issuer.issue("bob")
	if err != nil {
		t.Fatal(err)
	}
	alices, err := issuer.issue("alice")
	if err != nil {
		t.Fatal(err)
	}

	// The same secret, as after a restart with AUTH_JWT_SECRET kept, but bob
	// removed from AUTH_USERS.
	mw, err := Middleware(Config{Users: map[string]string{"alice": "pw"}, JWTSecret: secret})
	if err != nil {
		t.Fatal(err)
	}
	call := func(token string) error {
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
		_, err := mw.Unary(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/arrow.flight.protocol.FlightService/GetFlightInfo"},
			func(context.Context, any) (any, error) { return nil, nil })
		return err
	}
	if err := call(alices); err != nil {
		t.Fatalf("configured user's token refused: %v", err)
	}
	if err := call(bobs); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("removed user's token: err = %v, want Unauthenticated", err)
	}
}

func TestOIDCRequiresAudience(t *testing.T) {
	_, err := NewOIDCVerifier(context.Background(), "https://issuer.invalid", "")
	if err == nil || !strings.Contains(err.Error(), "OIDC_AUDIENCE") {
		t.Fatalf("issuer without audience: err = %v, want a refusal naming OIDC_AUDIENCE", err)
	}
}
