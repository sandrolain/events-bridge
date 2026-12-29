package utils_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/sandrolain/events-bridge/src/common/jwtauth"
	"github.com/sandrolain/events-bridge/src/common/tlsconfig"
	"github.com/sandrolain/events-bridge/src/utils"
)

func TestParseConfigRefusesBlocksThatAreNotEnabled(t *testing.T) {
	type config struct {
		TLS    tlsconfig.Config  `mapstructure:"tls"`
		Client *tlsconfig.Config `mapstructure:"client"`
		JWT    *jwtauth.Config   `mapstructure:"jwt" default:"{}"`
	}
	for name, tc := range map[string]struct {
		opts map[string]any
		want string // empty when accepted
	}{
		"nothing":             {},
		"null block":          {opts: map[string]any{"tls": nil, "jwt": nil}},
		"empty block":         {opts: map[string]any{"tls": map[string]any{}, "client": map[string]any{}}},
		"only disabled":       {opts: map[string]any{"tls": map[string]any{"enabled": false}}},
		"empty settings":      {opts: map[string]any{"tls": map[string]any{"certFile": "", "keyFile": nil}, "jwt": map[string]any{"requiredClaims": []any{}}}},
		"enabled":             {opts: map[string]any{"client": map[string]any{"enabled": true, "caCertFile": "ca.pem"}}},
		"enabled as text":     {opts: map[string]any{"client": map[string]any{"Enabled": "true", "caCertFile": "ca.pem"}}},
		"tls":                 {opts: map[string]any{"tls": map[string]any{"certFile": "cert.pem"}}, want: "set tls.enabled to true"},
		"pointer":             {opts: map[string]any{"client": map[string]any{"caCertFile": "ca.pem"}}, want: "set client.enabled to true"},
		"other letter case":   {opts: map[string]any{"TLS": map[string]any{"certFile": "cert.pem"}}, want: "set tls.enabled to true"},
		"other map type":      {opts: map[string]any{"tls": map[any]any{"certFile": "cert.pem"}}, want: "set tls.enabled to true"},
		"jwt":                 {opts: map[string]any{"jwt": map[string]any{"issuer": "issuer"}}, want: "set jwt.enabled to true"},
		"explicitly disabled": {opts: map[string]any{"jwt": map[string]any{"enabled": false, "issuer": "issuer"}}, want: "set jwt.enabled to true"},
	} {
		t.Run(name, func(t *testing.T) {
			err := utils.ParseConfig(tc.opts, new(config))
			if tc.want == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.want)
		})
	}
}
