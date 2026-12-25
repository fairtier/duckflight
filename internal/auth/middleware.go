// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Parts of this file, mainly the Handshake decoding and wrappedStream, are
// adapted from arrow/flight/server_auth.go in Apache Arrow Go
// (https://github.com/apache/arrow-go). FairTier changed them and wrote the
// rest.

package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/fairtier/duckflight/internal/grpcutil"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	authHeader   = "authorization"
	basicScheme  = "Basic"
	bearerScheme = "Bearer"
)

// ReadOnlyHeader lets a caller holding a read-write credential restrict a
// request to a read-only session: `x-duckflight-read-only: true` (or `1`).
// It can only take privileges away. `false`/`0` and absence leave the
// credential's own mode in place, and any other value is refused rather than
// guessed at, so a typo never silently runs read-write.
const ReadOnlyHeader = "x-duckflight-read-only"

// minJWTSecretLen is the shortest accepted AUTH_JWT_SECRET. HS256 tokens are
// only as strong as their key: a short secret is brute-forceable offline, and
// forging one yields a token with an attacker-chosen subject *and* session id,
// which is enough to take over another client's DuckDB session.
const minJWTSecretLen = 32

// identityCtxKey is the context key under which the authenticated identity is
// stored. Auth is handled here rather than via arrow-go's basic-auth
// middleware: that middleware parses the Authorization header before any
// validator runs and panics on malformed input (a bare `Bearer` slices past
// the end of the string; a `Basic` credential without a colon indexes past the
// end of the split), which an unauthenticated peer can trigger at will. gRPC
// does not recover handler panics, so each one takes the process down.
type identityCtxKey struct{}

// Identity is the value stored on the gRPC context by the auth middleware.
// Retrieve it with [IdentityFromContext], or pull just the session id with
// [SessionIDFromContext].
type Identity struct {
	// Subject is the authenticated principal (username, OIDC sub, or a static
	// marker like "static").
	Subject string
	// SessionID pins the client to a server-side session backed by a dedicated
	// DuckDB connection. For Handshake-issued JWTs this is a UUID generated at
	// issue time; for OIDC and static tokens it comes from the session cookie.
	// Empty for a request that sent none: it runs outside any session.
	SessionID string
	// NewSessionID is set when SessionID is empty: the session named by the
	// cookie offered with this response. A transaction begun without a session
	// opens it, so that a client that does keep the cookie finds its first
	// transaction in its session.
	NewSessionID string
	// Method is which backend accepted the credential, and SessionSource which
	// rung of the session-id precedence produced SessionID. Both are recorded
	// on the request span: when a client reports that its temp tables vanished
	// or that two clients collided on one session, these two labels are the
	// answer, and they are cheap, bounded and free of user identifiers.
	Method        string
	SessionSource string
	// ReadOnly routes the request to the read-only DuckDB instance and
	// subjects its SQL to the read-only statement policy. Set when the
	// credential is configured read-only, or when the caller asked for it
	// with [ReadOnlyHeader]; never cleared by anything the client sends.
	ReadOnly bool
}

// Values for [Identity.Method].
const (
	MethodStatic = "static"
	MethodJWT    = "jwt"
	MethodOIDC   = "oidc"
)

// Values for [Identity.SessionSource], in precedence order.
const (
	// SessionSourceJWT is a sid claim stamped into a handshake-issued JWT.
	SessionSourceJWT = "jwt"
	// SessionSourceCookie is a valid echoed session cookie.
	SessionSourceCookie = "cookie"
	// SessionSourceNone is a request without either, which has no session.
	SessionSourceNone = "none"
)

// Config bundles every auth backend the server can be wired with. Any nil/zero
// field disables that backend. At least one backend is required unless
// Disabled says, explicitly, that the server takes no credentials at all.
type Config struct {
	// Disabled runs the server without authentication (AUTH_DISABLED): every
	// network peer may run any SQL. Only ever an explicit choice — a server
	// with no backend configured and Disabled unset refuses to start, so a
	// missing Secret can never quietly produce an open server. Exclusive
	// with every backend below.
	Disabled bool
	// Users maps username → password for the Handshake basic-auth flow.
	Users map[string]string
	// JWTSecret signs/verifies HS256 tokens issued during Handshake.
	// Required iff Users is non-empty.
	JWTSecret []byte
	// JWTTTL is the lifetime of locally issued JWTs.
	JWTTTL time.Duration
	// OIDC, if non-nil, accepts tokens minted by an external IdP.
	OIDC *oidcVerifier
	// StaticTokens is the opaque-token allowlist (legacy AUTH_TOKENS).
	StaticTokens []string
	// ReadOnlyStaticTokens are opaque tokens whose every request is
	// read-only (AUTH_READONLY_TOKENS). A token listed in both lists is
	// read-only.
	ReadOnlyStaticTokens []string
	// ReadOnlyUsers names Users whose handshake-issued tokens are read-only
	// (AUTH_READONLY_USERS). Decided per request from the token's subject,
	// so changing the list affects tokens already issued.
	ReadOnlyUsers []string
	// Throttle, if non-nil, limits failed authentication before a
	// credential is checked and requests per principal after it.
	Throttle Throttle
}

// Throttle is the rate limiting the middleware applies around each
// credential check (implemented by internal/ratelimit). It runs inside the
// middleware rather than as a layer of its own because both of its limits
// need what only authentication knows: whether the credential was good, and
// whose it is.
type Throttle interface {
	// Admit runs before the credential is checked. credential is the request's
	// whole authorization header value, "" when there is none. An error
	// refuses the request unchecked.
	Admit(ctx context.Context, credential string) (Attempt, error)
	// AdmitAnonymous is the per-principal limit of a server without
	// authentication.
	AdmitAnonymous(ctx context.Context) error
}

// Attempt is one admitted credential check; exactly one of its methods is
// called with the outcome.
type Attempt interface {
	// Fail records that the credential was refused.
	Fail(ctx context.Context)
	// Succeed records that the credential authenticated principal, and
	// applies the principal's own limit; an error refuses the request.
	// alsoKnown are further authorization header values the client now holds
	// on the strength of this one (the bearer token a handshake issued).
	Succeed(ctx context.Context, principal string, alsoKnown ...string) error
}

// Backends names the auth backends a Config enables, for the startup log line.
func (c Config) Backends() []string {
	var out []string
	if len(c.Users) > 0 {
		out = append(out, "basic+jwt")
	}
	if len(c.StaticTokens) > 0 {
		out = append(out, "static-tokens")
	}
	if len(c.ReadOnlyStaticTokens) > 0 {
		out = append(out, "static-tokens(read-only)")
	}
	if len(c.ReadOnlyUsers) > 0 {
		out = append(out, "basic+jwt(read-only users)")
	}
	if c.OIDC != nil {
		out = append(out, "oidc")
	}
	return out
}

// ErrNoBackend is Middleware's answer to a Config with no backend that does
// not say Disabled.
var ErrNoBackend = errors.New("no auth backend configured: set AUTH_TOKENS, AUTH_USERS or OIDC_ISSUER, " +
	"or AUTH_DISABLED=true to run without authentication")

// Middleware builds the Flight ServerMiddleware. It never returns nil: with
// cfg.Disabled it is the anonymous middleware, which authenticates nobody but
// still honors [ReadOnlyHeader].
func Middleware(cfg Config) (*flight.ServerMiddleware, error) {
	hasBackend := len(cfg.Users) > 0 || len(cfg.StaticTokens) > 0 || len(cfg.ReadOnlyStaticTokens) > 0 || cfg.OIDC != nil
	switch {
	case cfg.Disabled && (hasBackend || len(cfg.ReadOnlyUsers) > 0):
		return nil, errors.New("AUTH_DISABLED is set together with an auth backend; choose one")
	case cfg.Disabled:
		return anonymousMiddleware(cfg.Throttle), nil
	case !hasBackend:
		return nil, ErrNoBackend
	}

	v := &validator{
		users:         cfg.Users,
		staticTokens:  make(map[[sha256.Size]byte]bool, len(cfg.StaticTokens)+len(cfg.ReadOnlyStaticTokens)),
		oidc:          cfg.OIDC,
		readOnlyUsers: make(map[string]bool, len(cfg.ReadOnlyUsers)),
		throttle:      cfg.Throttle,
	}
	for _, t := range cfg.StaticTokens {
		v.staticTokens[sha256.Sum256([]byte(t))] = false
	}
	// After the read-write tokens, so a token in both lists ends up read-only.
	for _, t := range cfg.ReadOnlyStaticTokens {
		v.staticTokens[sha256.Sum256([]byte(t))] = true
	}
	for _, u := range cfg.ReadOnlyUsers {
		if _, ok := cfg.Users[u]; !ok {
			return nil, fmt.Errorf("read-only user %q is not a configured user", u)
		}
		v.readOnlyUsers[u] = true
	}
	if len(cfg.Users) > 0 {
		secret := cfg.JWTSecret
		switch {
		case len(secret) == 0:
			buf := make([]byte, minJWTSecretLen)
			if _, err := rand.Read(buf); err != nil {
				return nil, err
			}
			secret = buf
			slog.Warn("AUTH_JWT_SECRET not set; generated ephemeral secret — handshake-issued tokens will not survive restart or work across replicas")
		case len(secret) < minJWTSecretLen:
			return nil, fmt.Errorf("AUTH_JWT_SECRET must be at least %d bytes, got %d", minJWTSecretLen, len(secret))
		}
		ttl := cfg.JWTTTL
		if ttl <= 0 {
			ttl = time.Hour
		}
		v.local = newLocalJWT(secret, ttl)
	}

	// The cookie key follows AUTH_JWT_SECRET even when the Handshake flow is
	// off, so a static/OIDC-only multi-replica deployment can keep cookies
	// valid across replicas by setting the secret.
	ca, err := newCookieAuthority(cfg.JWTSecret)
	if err != nil {
		return nil, err
	}
	v.cookies = ca

	m := flight.ServerMiddleware{
		Unary: func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if grpcutil.IsHealthMethod(info.FullMethod) {
				return handler(ctx, req)
			}
			authCtx, err := v.authenticate(ctx)
			if err != nil {
				return nil, err
			}
			return handler(authCtx, req)
		},
		Stream: func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if grpcutil.IsHealthMethod(info.FullMethod) {
				return handler(srv, ss)
			}
			if strings.HasSuffix(info.FullMethod, "/Handshake") {
				return v.handshake(srv, ss, handler)
			}
			authCtx, err := v.authenticate(ss.Context())
			if err != nil {
				return err
			}
			return handler(srv, &wrappedStream{ServerStream: ss, ctx: authCtx})
		},
	}
	return &m, nil
}

// wrappedStream overrides a server stream's context so downstream handlers see
// the authenticated identity.
type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedStream) Context() context.Context { return w.ctx }

// validator implements the auth backends.
type validator struct {
	users map[string]string
	local *localJWT
	oidc  *oidcVerifier
	// staticTokens maps a token digest to whether it is read-only.
	staticTokens  map[[sha256.Size]byte]bool
	readOnlyUsers map[string]bool
	// cookies mints/verifies the session cookie that gives static/OIDC
	// clients a per-client session id independent of the transport. Always
	// non-nil when the middleware is enabled.
	cookies *cookieAuthority
	// throttle is nil when no limit is configured.
	throttle Throttle
}

// checked runs verify, which checks the request's credential and returns its
// principal, between the throttle's Admit and its verdict.
func (v *validator) checked(ctx context.Context, verify func() (principal string, alsoKnown []string, err error)) error {
	if v.throttle == nil {
		_, _, err := verify()
		return err
	}
	att, err := v.throttle.Admit(ctx, rawAuthorization(ctx))
	if err != nil {
		return err
	}
	principal, alsoKnown, err := verify()
	if err != nil {
		att.Fail(ctx)
		return err
	}
	return att.Succeed(ctx, principal, alsoKnown...)
}

// rawAuthorization is the request's authorization header as the throttle
// keys it: the first value, trimmed, "" when absent.
func rawAuthorization(ctx context.Context) string {
	md, _ := metadata.FromIncomingContext(ctx)
	vals := md.Get(authHeader)
	if len(vals) == 0 {
		return ""
	}
	return strings.TrimSpace(vals[0])
}

// principalKey names whom a rate limit counts an identity against. Every
// static token has the subject "static", so a static token counts by its
// digest; the key lives in memory only and is never logged.
func principalKey(id Identity, token string) string {
	switch id.Method {
	case MethodStatic:
		sum := sha256.Sum256([]byte(token))
		return "static:" + hex.EncodeToString(sum[:8])
	case MethodJWT:
		return "user:" + id.Subject
	default:
		return id.Method + ":" + id.Subject
	}
}

// credentialFromContext pulls `Authorization: <scheme> <credential>` out of the
// request metadata. It is deliberately strict about the header's shape —
// every malformed variant is rejected here, before any parsing that assumes
// well-formed input.
func credentialFromContext(ctx context.Context) (scheme, credential string, err error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", "", status.Error(codes.Unauthenticated, "missing authorization header")
	}
	vals := md.Get(authHeader)
	if len(vals) == 0 {
		return "", "", status.Error(codes.Unauthenticated, "missing authorization header")
	}
	scheme, credential, found := strings.Cut(strings.TrimSpace(vals[0]), " ")
	if !found {
		return "", "", status.Error(codes.Unauthenticated, "malformed authorization header: expected '<scheme> <credential>'")
	}
	// Only the separating space is trimmed, per the HTTP auth grammar;
	// trailing whitespace can be significant in a credential.
	credential = strings.TrimLeft(credential, " ")
	if scheme == "" || credential == "" {
		return "", "", status.Error(codes.Unauthenticated, "malformed authorization header: empty scheme or credential")
	}
	return scheme, credential, nil
}

// authenticate validates the bearer token on a non-Handshake call and returns
// a context carrying the resulting [Identity].
func (v *validator) authenticate(ctx context.Context) (context.Context, error) {
	var (
		id        Identity
		setCookie string
	)
	err := v.checked(ctx, func() (string, []string, error) {
		scheme, credential, err := credentialFromContext(ctx)
		if err != nil {
			return "", nil, err
		}
		if scheme != bearerScheme {
			return "", nil, status.Errorf(codes.Unauthenticated, "unsupported authorization scheme %q", scheme)
		}
		id, setCookie, err = v.identify(ctx, credential)
		if err != nil {
			return "", nil, err
		}
		return principalKey(id, credential), nil, nil
	})
	if err != nil {
		return nil, err
	}
	selfRestricted, err := readOnlyRequested(ctx)
	if err != nil {
		return nil, err
	}
	id.ReadOnly = id.ReadOnly || selfRestricted

	// Attributes on the RPC's existing span rather than a span of their own:
	// authentication is a step inside the call, not a unit of work worth its
	// own timing. Deliberately absent is the subject — a username or an OIDC
	// `sub` is a user identifier, and spans travel to the collector.
	trace.SpanFromContext(ctx).SetAttributes(
		attribute.String("auth.method", id.Method),
		attribute.String("session.source", id.SessionSource),
		attribute.String("session.id", id.SessionID),
		attribute.Bool("auth.read_only", id.ReadOnly),
	)
	if setCookie != "" {
		// Best effort: a client without a cookie jar ignores it, and a
		// SetHeader failure only means the next request has no session
		// either — never a reason to fail the RPC.
		if err := grpc.SetHeader(ctx, metadata.Pairs("set-cookie", setCookie)); err != nil {
			slog.Debug("session set-cookie not sent", slog.String("error", err.Error()))
		}
	}
	return context.WithValue(ctx, identityCtxKey{}, id), nil
}

// handshake implements the Flight Handshake exchange: Basic credentials in,
// a freshly minted bearer token back on the response trailer.
//
// A bearer token is checked like on any other call and answered with nothing
// new: the JDBC driver opens with it and then sends the same token with every
// call, which is where its rights are decided.
func (v *validator) handshake(srv any, ss grpc.ServerStream, handler grpc.StreamHandler) error {
	// Anything but Basic, a missing or malformed header included, is checked
	// as on any other call, which also refuses it the same way.
	if scheme, _, err := credentialFromContext(ss.Context()); err != nil || scheme != basicScheme {
		ctx, err := v.authenticate(ss.Context())
		if err != nil {
			return err
		}
		return handler(srv, &wrappedStream{ServerStream: ss, ctx: ctx})
	}

	var token string
	err := v.checked(ss.Context(), func() (string, []string, error) {
		_, credential, err := credentialFromContext(ss.Context())
		if err != nil {
			return "", nil, err
		}
		raw, err := base64.RawStdEncoding.DecodeString(credential)
		if err != nil {
			if raw, err = base64.StdEncoding.DecodeString(credential); err != nil {
				return "", nil, status.Errorf(codes.Unauthenticated, "invalid basic auth encoding: %s", err)
			}
		}
		// A credential without a colon has no password field at all. Splitting
		// and indexing blindly is what panics arrow-go's own middleware.
		username, password, found := strings.Cut(string(raw), ":")
		if !found {
			return "", nil, status.Error(codes.Unauthenticated, "malformed basic auth credential: expected 'username:password'")
		}
		token, err = v.issueToken(username, password)
		if err != nil {
			return "", nil, err
		}
		// The issued token is as good as the password it was issued for.
		return "user:" + username, []string{bearerScheme + " " + token}, nil
	})
	if err != nil {
		return err
	}

	ss.SetTrailer(metadata.New(map[string]string{authHeader: bearerScheme + " " + token}))
	return handler(srv, ss)
}

// issueToken validates Basic credentials and mints a local JWT.
func (v *validator) issueToken(username, password string) (string, error) {
	if v.local == nil {
		return "", status.Error(codes.Unauthenticated, "basic auth not enabled")
	}
	expected, ok := v.users[username]
	if !ok || subtle.ConstantTimeCompare([]byte(expected), []byte(password)) != 1 {
		return "", status.Error(codes.Unauthenticated, "invalid username or password")
	}
	tok, err := v.local.issue(username)
	if err != nil {
		return "", status.Errorf(codes.Internal, "issue jwt: %s", err)
	}
	return tok, nil
}

// matchesStaticToken reports whether token is in the allowlist and whether it
// is a read-only token, comparing digests in constant time and without
// short-circuiting on the first match. The digest already destroys any prefix
// correlation an attacker could time, so this is consistency with the
// password path rather than a live fix.
func (v *validator) matchesStaticToken(token string) (match, readOnly bool) {
	sum := sha256.Sum256([]byte(token))
	var m, ro int
	for candidate, isRO := range v.staticTokens {
		eq := subtle.ConstantTimeCompare(sum[:], candidate[:])
		m |= eq
		if isRO {
			ro |= eq
		}
	}
	return m == 1, ro == 1
}

// readOnlyRequested parses [ReadOnlyHeader].
func readOnlyRequested(ctx context.Context) (bool, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return false, nil
	}
	vals := md.Get(ReadOnlyHeader)
	if len(vals) == 0 {
		return false, nil
	}
	ro := false
	for _, val := range vals {
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "true", "1":
			ro = true
		case "false", "0", "":
		default:
			return false, status.Errorf(codes.InvalidArgument,
				"invalid %s header %q: expected true or false", ReadOnlyHeader, val)
		}
	}
	return ro, nil
}

// identify resolves a bearer token to an [Identity]. The second return value
// is a Set-Cookie header value to send back, or "" — returned rather than set
// here so identify stays free of gRPC side effects.
func (v *validator) identify(ctx context.Context, token string) (Identity, string, error) {
	if ok, readOnly := v.matchesStaticToken(token); ok {
		// Bind to the raw token: every static token shares the "static"
		// subject, so binding to the subject would merge distinct tokens
		// that happen to present the same cookie.
		sid, newSID, setCookie, src := v.sessionForToken(ctx, token)
		return Identity{
			Subject:       "static",
			SessionID:     sid,
			NewSessionID:  newSID,
			Method:        MethodStatic,
			SessionSource: src,
			ReadOnly:      readOnly,
		}, setCookie, nil
	}

	iss, err := tokenIssuer(token)
	if err != nil {
		// Not a JWT and not in the static allowlist.
		return Identity{}, "", status.Error(codes.Unauthenticated, "invalid bearer token")
	}

	switch {
	case v.oidc != nil && iss == v.oidc.issuer:
		sub, err := v.oidc.verify(token)
		if err != nil {
			return Identity{}, "", status.Errorf(codes.Unauthenticated, "oidc: %s", err)
		}
		// An external issuer can't stamp our session ids, so use the cookie.
		// Bind to issuer+subject rather than the raw token: OAuth refresh
		// rotates the token mid-session, and rebinding on every rotation
		// would orphan the client's temp tables and open transactions.
		sid, newSID, setCookie, src := v.sessionForToken(ctx, "oidc\x00"+v.oidc.issuer+"\x00"+sub)
		return Identity{
			Subject:       sub,
			SessionID:     sid,
			NewSessionID:  newSID,
			Method:        MethodOIDC,
			SessionSource: src,
		}, setCookie, nil
	case v.local != nil && iss == localJWTIssuer:
		sub, sid, err := v.local.verify(token)
		if err != nil {
			return Identity{}, "", status.Errorf(codes.Unauthenticated, "jwt: %s", err)
		}
		// A token with a server-stamped sid needs no cookie. An old token
		// minted before the sid claim existed is exactly the "no stamped
		// sid" case the cookie exists for.
		// A token outlives the AUTH_USERS entry it was issued for: removing a
		// user has to end its tokens too, not only its next handshake.
		if _, ok := v.users[sub]; !ok {
			return Identity{}, "", status.Error(codes.Unauthenticated, "jwt: unknown user")
		}
		if sid != "" {
			return Identity{
				Subject:       sub,
				SessionID:     sid,
				Method:        MethodJWT,
				SessionSource: SessionSourceJWT,
				ReadOnly:      v.readOnlyUsers[sub],
			}, "", nil
		}
		sid, newSID, setCookie, src := v.sessionForToken(ctx, token)
		return Identity{
			Subject:       sub,
			SessionID:     sid,
			NewSessionID:  newSID,
			Method:        MethodJWT,
			SessionSource: src,
			ReadOnly:      v.readOnlyUsers[sub],
		}, setCookie, nil
	default:
		return Identity{}, "", status.Error(codes.Unauthenticated, "unknown token issuer")
	}
}

// sessionForToken resolves the session for a bearer token that carries no
// server-stamped session id of its own: the one named by a valid echoed
// session cookie, or none. A fresh cookie is minted for a request without one,
// so a client that keeps cookies has a session from its second request on.
//
// Nothing else about a request identifies its client. The network address is
// not a substitute: behind an L7 proxy it is the proxy's, which many clients
// share, and a proxy is not obliged to say that it is there.
func (v *validator) sessionForToken(ctx context.Context, binding string) (sid, newSID, setCookie, source string) {
	if val, ok := incomingSessionCookie(ctx); ok {
		if id, ok := v.cookies.verify(val); ok {
			return cookieSessionID(id, binding), "", "", SessionSourceCookie
		}
	}
	id, value, err := v.cookies.mint()
	if err != nil {
		slog.Warn("session cookie mint failed", slog.String("error", err.Error()))
		return "", "", "", SessionSourceNone
	}
	newSID = cookieSessionID(id, binding)
	return "", newSID, (&http.Cookie{Name: sessionCookieName, Value: value}).String(), SessionSourceNone
}

// IdentityFromContext returns the authenticated [Identity] attached by the
// auth middleware, or (zero, false) if none is present (auth disabled).
func IdentityFromContext(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(identityCtxKey{}).(Identity)
	return id, ok
}

// ReadOnlyFromContext reports whether the request is read-only: its
// credential is, or it asked to be with [ReadOnlyHeader]. With auth disabled
// only the header can make a request read-only, and it does.
func ReadOnlyFromContext(ctx context.Context) bool {
	if ro, _ := ctx.Value(anonymousReadOnlyCtxKey{}).(bool); ro {
		return true
	}
	id, _ := IdentityFromContext(ctx)
	return id.ReadOnly
}

// anonymousReadOnlyCtxKey marks a read-only request on a server without
// authentication. It is not an [Identity]: IdentityFromContext keeps saying
// "unauthenticated", which is what decides the anonymous session behavior.
type anonymousReadOnlyCtxKey struct{}

// anonymousMiddleware is the middleware of a server with AUTH_DISABLED. It
// authenticates nobody, and still applies [ReadOnlyHeader]: a caller that asks
// for a read-only session gets one (or a refusal), never a read-write one.
func anonymousMiddleware(throttle Throttle) *flight.ServerMiddleware {
	withHeader := func(ctx context.Context) (context.Context, error) {
		if throttle != nil {
			if err := throttle.AdmitAnonymous(ctx); err != nil {
				return nil, err
			}
		}
		ro, err := readOnlyRequested(ctx)
		if err != nil || !ro {
			return ctx, err
		}
		trace.SpanFromContext(ctx).SetAttributes(attribute.Bool("auth.read_only", true))
		return context.WithValue(ctx, anonymousReadOnlyCtxKey{}, true), nil
	}
	return &flight.ServerMiddleware{
		Unary: func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			if grpcutil.IsHealthMethod(info.FullMethod) {
				return handler(ctx, req)
			}
			ctx, err := withHeader(ctx)
			if err != nil {
				return nil, err
			}
			return handler(ctx, req)
		},
		Stream: func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			if grpcutil.IsHealthMethod(info.FullMethod) {
				return handler(srv, ss)
			}
			ctx, err := withHeader(ss.Context())
			if err != nil {
				return err
			}
			return handler(srv, &wrappedStream{ServerStream: ss, ctx: ctx})
		},
	}
}

// SessionIDFromContext returns the session id of the authenticated request,
// or "" if none is present.
func SessionIDFromContext(ctx context.Context) string {
	id, _ := IdentityFromContext(ctx)
	return id.SessionID
}

// NewOIDCVerifier exposes oidc construction so cmd/server can build it during
// startup. Errors here should fail-fast.
//
// The audience is required: without it every token the issuer signs for any
// of its clients would be accepted here.
func NewOIDCVerifier(ctx context.Context, issuer, audience string) (*oidcVerifier, error) {
	if issuer == "" {
		return nil, errors.New("issuer required")
	}
	return newOIDCVerifier(ctx, issuer, audience)
}
