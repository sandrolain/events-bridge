package secrets

import (
	"crypto/sha256"
	"crypto/subtle"
)

// Equal reports whether a and b hold the same value. It compares in constant time with respect to
// the contents and the lengths of the values: both sides are hashed first, so a length mismatch
// does not return early. Use it for every comparison against a configured secret or credential.
func Equal(a, b string) bool {
	ha := sha256.Sum256([]byte(a))
	hb := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ha[:], hb[:]) == 1
}
