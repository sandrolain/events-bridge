package secrets

import "testing"

func TestEqual(t *testing.T) {
	tests := []struct {
		name string
		a, b string
		want bool
	}{
		{"same value", "s3cret", "s3cret", true},
		{"different value", "s3cret", "s3creX", false},
		{"prefix of secret", "s3c", "s3cret", false},
		{"longer than secret", "s3cret-extra", "s3cret", false},
		{"both empty", "", "", true},
		{"empty against secret", "", "s3cret", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Equal(tt.a, tt.b); got != tt.want {
				t.Fatalf("Equal(%q, %q) = %v, want %v", tt.a, tt.b, got, tt.want)
			}
		})
	}
}
