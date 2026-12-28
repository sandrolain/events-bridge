package functionmanager

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/sandrolain/events-bridge/src/connectors"
)

func TestValidateName(t *testing.T) {
	tests := []struct {
		name string
		want bool
	}{
		{name: "a", want: true},
		{name: "0", want: true},
		{name: "a-b-9", want: true},
		{name: strings.Repeat("a", 63), want: true},
		{name: "", want: false},
		{name: strings.Repeat("a", 64), want: false},
		{name: "-a", want: false},
		{name: "a-", want: false},
		{name: "A", want: false},
		{name: "a_b", want: false},
		{name: "a.b", want: false},
		{name: "é", want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if err := ValidateName(test.name); (err == nil) != test.want {
				t.Fatalf("ValidateName(%q) error = %v, want valid %t", test.name, err, test.want)
			}
		})
	}
}

func TestSourceConfig(t *testing.T) {
	dataDir := filepath.Join(string(filepath.Separator), "var", "lib", "functions")
	remoteURL := "https://example.test/alpha.git"
	remoteHash := sha256.Sum256([]byte(remoteURL))
	otherHash := sha256.Sum256([]byte("https://example.test/beta.git"))
	repository := filepath.Join(dataDir, "alpha", "repository-"+fmt.Sprintf("%x", remoteHash[:4]))
	tests := []struct {
		name      string
		cfg       connectors.BuildSourceConfig
		dataDir   string
		function  string
		wantPath  any
		wantError bool
	}{
		{name: "git default", cfg: connectors.BuildSourceConfig{Type: "git", Options: map[string]any{"remoteUrl": remoteURL}}, dataDir: dataDir, function: "alpha", wantPath: repository},
		{name: "git remote URL isolates repository", cfg: connectors.BuildSourceConfig{Type: "git", Options: map[string]any{"remoteUrl": "https://example.test/beta.git"}}, dataDir: dataDir, function: "alpha", wantPath: filepath.Join(dataDir, "alpha", "repository-"+fmt.Sprintf("%x", otherHash[:4]))},
		{name: "git preserves repository path", cfg: connectors.BuildSourceConfig{Type: "git", Options: map[string]any{"repositoryPath": "relative/as-given"}}, dataDir: dataDir, function: "alpha", wantPath: "relative/as-given"},
		{name: "git preserves present nil path", cfg: connectors.BuildSourceConfig{Type: "git", Options: map[string]any{"repositoryPath": nil}}, dataDir: dataDir, function: "alpha", wantPath: nil},
		{name: "other type unchanged", cfg: connectors.BuildSourceConfig{Type: "filesystem"}, dataDir: dataDir, function: "alpha"},
		{name: "data directory relative", cfg: connectors.BuildSourceConfig{Type: "git"}, dataDir: "relative", function: "alpha", wantError: true},
		{name: "data directory unclean", cfg: connectors.BuildSourceConfig{Type: "git"}, dataDir: dataDir + "/../functions", function: "alpha", wantError: true},
		{name: "invalid function name", cfg: connectors.BuildSourceConfig{Type: "git"}, dataDir: dataDir, function: "../alpha", wantError: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			originalOptions := cloneOptions(test.cfg.Options)
			got, err := SourceConfig(test.cfg, test.dataDir, test.function)
			if (err != nil) != test.wantError {
				t.Fatalf("SourceConfig() error = %v, wantError %t", err, test.wantError)
			}
			if test.wantError {
				return
			}
			if got.Options["repositoryPath"] != test.wantPath {
				t.Errorf("repositoryPath = %#v, want %#v", got.Options["repositoryPath"], test.wantPath)
			}
			if len(test.cfg.Options) != len(originalOptions) {
				t.Fatalf("input options changed: got %#v, want %#v", test.cfg.Options, originalOptions)
			}
			for key, value := range originalOptions {
				if test.cfg.Options[key] != value {
					t.Fatalf("input option %q changed: got %#v, want %#v", key, test.cfg.Options[key], value)
				}
			}
		})
	}
}

func TestPrepareContext(t *testing.T) {
	tests := []struct {
		name       string
		dockerfile string
		setup      func(t *testing.T, dir string)
		wantError  bool
		wantPath   string
	}{
		{name: "valid nested Dockerfile", dockerfile: "nested/Dockerfile", setup: func(t *testing.T, dir string) { writeFile(t, filepath.Join(dir, "nested", "Dockerfile"), 0o600) }},
		{name: "absolute path", dockerfile: filepath.Join(string(filepath.Separator), "Dockerfile"), wantError: true, wantPath: filepath.Join(string(filepath.Separator), "Dockerfile")},
		{name: "parent traversal", dockerfile: "../Dockerfile", wantError: true, wantPath: "../Dockerfile"},
		{name: "embedded parent", dockerfile: "nested/../Dockerfile", wantError: true, wantPath: "nested/../Dockerfile"},
		{name: "dot segment", dockerfile: "nested/./Dockerfile", wantError: true, wantPath: "nested/./Dockerfile"},
		{name: "repeated separator", dockerfile: "nested//Dockerfile", wantError: true, wantPath: "nested//Dockerfile"},
		{name: "backslash", dockerfile: `nested\Dockerfile`, wantError: true, wantPath: `nested\Dockerfile`},
		{name: "missing", dockerfile: "Dockerfile", wantError: true, wantPath: "Dockerfile"},
		{name: "directory", dockerfile: "Dockerfile", setup: func(t *testing.T, dir string) {
			if err := os.Mkdir(filepath.Join(dir, "Dockerfile"), 0o700); err != nil {
				t.Fatal(err)
			}
		}, wantError: true, wantPath: "Dockerfile"},
		{name: "symlink Dockerfile", dockerfile: "Dockerfile", setup: func(t *testing.T, dir string) {
			if err := os.Symlink("outside", filepath.Join(dir, "Dockerfile")); err != nil {
				t.Fatal(err)
			}
		}, wantError: true, wantPath: "Dockerfile"},
		{name: "symlink parent", dockerfile: "link/Dockerfile", setup: func(t *testing.T, dir string) {
			if err := os.Mkdir(filepath.Join(dir, "real"), 0o700); err != nil {
				t.Fatal(err)
			}
			writeFile(t, filepath.Join(dir, "real", "Dockerfile"), 0o600)
			if err := os.Symlink("real", filepath.Join(dir, "link")); err != nil {
				t.Fatal(err)
			}
		}, wantError: true, wantPath: "link"},
		{name: "symlink elsewhere in tree", dockerfile: "Dockerfile", setup: func(t *testing.T, dir string) {
			writeFile(t, filepath.Join(dir, "Dockerfile"), 0o600)
			if err := os.Symlink("Dockerfile", filepath.Join(dir, "link")); err != nil {
				t.Fatal(err)
			}
		}, wantError: true, wantPath: "link"},
		{name: "special file in tree", dockerfile: "Dockerfile", setup: func(t *testing.T, dir string) {
			writeFile(t, filepath.Join(dir, "Dockerfile"), 0o600)
			if err := syscall.Mkfifo(filepath.Join(dir, "pipe"), 0o600); err != nil {
				t.Fatal(err)
			}
		}, wantError: true, wantPath: "pipe"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dir := t.TempDir()
			if test.setup != nil {
				test.setup(t, dir)
			}
			err := PrepareContext(dir, test.dockerfile)
			if (err != nil) != test.wantError {
				t.Fatalf("PrepareContext() error = %v, wantError %t", err, test.wantError)
			}
			if test.wantError && !strings.Contains(err.Error(), strconv.Quote(test.wantPath)) {
				t.Errorf("error %q does not name path %q", err, test.wantPath)
			}
			if !test.wantError {
				assertMode(t, filepath.Join(dir, "nested"), 0o755)
				assertMode(t, filepath.Join(dir, "nested", "Dockerfile"), 0o644)
				assertMode(t, dir, 0o755)
			}
		})
	}
}

func TestPrepareContextRestoresFileModes(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "Dockerfile"), 0o600)
	writeFile(t, filepath.Join(dir, "run.sh"), 0o700)
	writeFile(t, filepath.Join(dir, "data"), 0o600)
	if err := os.Mkdir(filepath.Join(dir, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	writeFile(t, filepath.Join(dir, "nested", "run"), 0o600|0o100)

	if err := PrepareContext(dir, "Dockerfile"); err != nil {
		t.Fatal(err)
	}
	assertMode(t, dir, 0o755)
	assertMode(t, filepath.Join(dir, "nested"), 0o755)
	assertMode(t, filepath.Join(dir, "Dockerfile"), 0o644)
	assertMode(t, filepath.Join(dir, "data"), 0o644)
	assertMode(t, filepath.Join(dir, "run.sh"), 0o755)
	assertMode(t, filepath.Join(dir, "nested", "run"), 0o755)
}

func TestPrepareContextDoesNotFollowExternalSymlink(t *testing.T) {
	dir := t.TempDir()
	external := filepath.Join(t.TempDir(), "external")
	writeFile(t, filepath.Join(dir, "Dockerfile"), 0o600)
	writeFile(t, external, 0o600)
	if err := os.Symlink(external, filepath.Join(dir, "outside")); err != nil {
		t.Fatal(err)
	}
	if err := PrepareContext(dir, "Dockerfile"); err == nil {
		t.Fatal("PrepareContext() succeeded with an external symlink")
	}
	assertMode(t, external, 0o600)
}

func cloneOptions(options map[string]any) map[string]any {
	if options == nil {
		return nil
	}
	copy := make(map[string]any, len(options))
	for key, value := range options {
		copy[key] = value
	}
	return copy
}

func writeFile(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("test"), mode); err != nil {
		t.Fatal(err)
	}
}

func assertMode(t *testing.T, path string, want os.FileMode) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != want {
		t.Errorf("mode for %q = %04o, want %04o", path, got, want)
	}
}
