package shared

import (
	"testing"

	githttp "github.com/go-git/go-git/v5/plumbing/transport/http"
)

func TestBuildAuthCredentialOutcomes(t *testing.T) {
	if auth, err := BuildAuth(AuthConfig{}); err != nil || auth != nil {
		t.Fatalf("empty auth = (%T, %v), want (nil, nil)", auth, err)
	}
	if auth, err := BuildAuth(AuthConfig{Username: "incomplete"}); err != nil || auth != nil {
		t.Fatalf("incomplete HTTP auth = (%T, %v), want (nil, nil)", auth, err)
	}
	auth, err := BuildAuth(AuthConfig{Username: "worker", Password: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	basic, ok := auth.(*githttp.BasicAuth)
	if !ok || basic.Username != "worker" || basic.Password != "secret" {
		t.Fatalf("HTTP auth = %#v, want credentials for worker", auth)
	}
	if _, err := BuildAuth(AuthConfig{SSHKeyFile: "/missing/id_ed25519"}); err == nil {
		t.Fatal("BuildAuth accepted a missing SSH key")
	}
}
