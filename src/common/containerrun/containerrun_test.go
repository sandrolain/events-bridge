package containerrun

import (
	"strings"
	"testing"
)

func TestFlagsAlwaysDropCapabilitiesAndForbidPrivilegeGain(t *testing.T) {
	flags := strings.Join(Policy{}.Flags(), " ")
	for _, want := range []string{"--rm", "--cap-drop=ALL", "--security-opt=no-new-privileges"} {
		if !strings.Contains(flags, want) {
			t.Fatalf("flags %q missing %q", flags, want)
		}
	}
}

func TestFlagsKeepOmitsRemove(t *testing.T) {
	flags := strings.Join((Policy{Keep: true}).Flags(), " ")
	if strings.Contains(flags, "--rm") {
		t.Fatalf("keep policy emitted --rm: %s", flags)
	}
	for _, want := range []string{"--cap-drop=ALL", "--security-opt=no-new-privileges"} {
		if !strings.Contains(flags, want) {
			t.Fatalf("flags %q missing %q", flags, want)
		}
	}
}

func TestFlagsIncludeOnlyConfiguredLimits(t *testing.T) {
	p := Policy{Network: "none", ReadOnly: true, User: "1:1", PidsLimit: 7, Memory: "1g", CPUs: "2", Tmpfs: []string{"/tmp:rw"}}
	flags := strings.Join(p.Flags(), " ")
	for _, want := range []string{"--network=none", "--read-only", "--user=1:1", "--pids-limit=7", "--memory=1g", "--cpus=2", "--tmpfs=/tmp:rw"} {
		if !strings.Contains(flags, want) {
			t.Fatalf("flags %q missing %q", flags, want)
		}
	}
	bare := strings.Join(Policy{}.Flags(), " ")
	for _, unwanted := range []string{"--network", "--read-only", "--memory", "--cpus", "--pids-limit", "--tmpfs"} {
		if strings.Contains(bare, unwanted) {
			t.Fatalf("empty policy emitted %q: %s", unwanted, bare)
		}
	}
}
