package jwtauth

import (
	"crypto/rand"
	"crypto/rsa"
	"log/slog"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/require"
)

func TestValidatorRefusesInvalidTokens(t *testing.T) {
	jwks := SetupMockJWKSServer(t)
	t.Cleanup(jwks.Close)
	validator, err := NewValidator(&Config{
		Enabled: true, JWKsURL: jwks.URL(), JWKsRefreshInterval: time.Hour, Issuer: "issuer", Audience: "audience",
		AllowedAlgorithms: []string{"RS256"}, ClockSkew: 10 * time.Second,
	}, slog.New(slog.DiscardHandler))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, validator.Close()) })
	otherKey, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	now := time.Now()
	at := func(offset time.Duration) int64 { return now.Add(offset).Unix() }
	for name, tc := range map[string]struct {
		claims jwt.MapClaims // added to valid claims; nil values are removed
		method jwt.SigningMethod
		key    any
		header map[string]any
		want   string // empty when the token is valid
	}{
		"valid":                     {},
		"expired within clock skew": {claims: jwt.MapClaims{"exp": at(-2 * time.Second)}},
		"future within clock skew":  {claims: jwt.MapClaims{"nbf": at(5 * time.Second), "iat": at(5 * time.Second)}},
		"one of many audiences":     {claims: jwt.MapClaims{"aud": []string{"other", "audience"}}},
		"expired":                   {claims: jwt.MapClaims{"exp": at(-time.Minute)}, want: "expired"},
		"without expiry":            {claims: jwt.MapClaims{"exp": nil}, want: "missing exp"},
		"not yet valid":             {claims: jwt.MapClaims{"nbf": at(time.Minute)}, want: "not valid yet"},
		"malformed not-before":      {claims: jwt.MapClaims{"nbf": "soon"}, want: "nbf"},
		"issued in the future":      {claims: jwt.MapClaims{"iat": at(time.Minute)}, want: "issued in the future"},
		"other issuer":              {claims: jwt.MapClaims{"iss": "other"}, want: "invalid issuer"},
		"without issuer":            {claims: jwt.MapClaims{"iss": nil}, want: "invalid issuer"},
		"other audience":            {claims: jwt.MapClaims{"aud": "other"}, want: "invalid audience"},
		"without audience":          {claims: jwt.MapClaims{"aud": nil}, want: "invalid audience"},
		"without signature":         {method: jwt.SigningMethodNone, key: jwt.UnsafeAllowNoneSignatureType, want: "unexpected signing method"},
		"signed with public key":    {method: jwt.SigningMethodHS256, key: jwks.publicKey.N.Bytes(), want: "unexpected signing method"},
		"algorithm not allowed":     {method: jwt.SigningMethodRS512, want: "unexpected signing method"},
		"signed with another key":   {key: otherKey, want: "signature is invalid"},
		"without key ID":            {header: map[string]any{"kid": nil}, want: "missing kid"},
		"empty key ID":              {header: map[string]any{"kid": ""}, want: "kid is empty"},
	} {
		t.Run(name, func(t *testing.T) {
			claims := jwt.MapClaims{"iss": "issuer", "aud": "audience", "exp": at(time.Hour)}
			for claim, value := range tc.claims {
				claims[claim] = value
				if value == nil {
					delete(claims, claim)
				}
			}
			if tc.method == nil {
				tc.method = jwt.SigningMethodRS256
			}
			if tc.key == nil {
				tc.key = jwks.privateKey
			}
			token := jwt.NewWithClaims(tc.method, claims)
			token.Header["kid"] = jwks.KID()
			for field, value := range tc.header {
				token.Header[field] = value
			}
			signed, err := token.SignedString(tc.key)
			require.NoError(t, err)
			_, err = validator.ValidateToken(signed)
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}
