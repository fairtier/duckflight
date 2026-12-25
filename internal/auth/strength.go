package auth

import "math"

// MinSecretBits is the strength below which a static token or
// AUTH_JWT_SECRET earns a startup warning. Static tokens are not throttled before they are checked
// (README "Rate limiting"): guessing is held off by the token's size alone,
// so it must be out of reach of an online attacker with unlimited time.
// 128 bits is the usual security level for a secret that never expires
// (`openssl rand -hex 16`); a 32-character random hex string meets it
// exactly. A random 22-character base64 string usually passes, but one
// without a digit or symbol (about 1 in 100) does not: use 24 or more.
// It holds all the more for AUTH_JWT_SECRET, which a handshake token lets
// anyone test offline.
const MinSecretBits = 128

// EstimatedBits estimates the entropy of token as length × log2(alphabet).
// The alphabet is 16 when every character is a hex digit (the common
// `openssl rand -hex` form), otherwise the union of the character classes
// present: lower case 26, upper case 26, digits 10, anything else 33.
//
// It is what a random string of that length and alphabet would hold, so it
// is an upper bound: a short or single-class token is reported as weak, but
// a long word or a repeated character is not caught. A warning means the
// token is weak; no warning does not prove that it is random.
func EstimatedBits(token string) float64 {
	var lower, upper, digit, other, nonHex bool
	n := 0
	for _, r := range token {
		n++
		switch {
		case r >= 'a' && r <= 'z':
			lower = true
			nonHex = nonHex || r > 'f'
		case r >= 'A' && r <= 'Z':
			upper = true
			nonHex = nonHex || r > 'F'
		case r >= '0' && r <= '9':
			digit = true
		default:
			other = true
			nonHex = true
		}
	}
	if n == 0 {
		return 0
	}
	alphabet := 0
	if !nonHex && (lower || upper) {
		alphabet = 16
	} else {
		for _, c := range []struct {
			present bool
			size    int
		}{{lower, 26}, {upper, 26}, {digit, 10}, {other, 33}} {
			if c.present {
				alphabet += c.size
			}
		}
	}
	return float64(n) * math.Log2(float64(alphabet))
}

// WeakJWTSecret reports whether a set AUTH_JWT_SECRET is below
// MinSecretBits. Unset is not weak: the server then generates a random one.
// Middleware refuses one shorter than minJWTSecretLen when AUTH_USERS is set;
// this flags one that passes that floor yet estimates below MinSecretBits
// (32 digits estimate at 106 bits).
func WeakJWTSecret(secret []byte) bool {
	return len(secret) > 0 && EstimatedBits(string(secret)) < MinSecretBits
}

// WeakStaticTokens returns the 1-based positions in tokens of the entries
// whose EstimatedBits is below MinSecretBits. It returns positions, never
// the tokens, so the caller can name a weak token without logging it.
func WeakStaticTokens(tokens []string) []int {
	var weak []int
	for i, t := range tokens {
		if EstimatedBits(t) < MinSecretBits {
			weak = append(weak, i+1)
		}
	}
	return weak
}
