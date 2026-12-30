package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func fileNames(src source) []string {
	names := make([]string, 0, len(src.Files))
	for _, f := range src.Files {
		names = append(names, f.Name)
	}
	return names
}

func TestIsLicenceFile(t *testing.T) {
	tests := map[string]bool{
		"LICENSE":         true,
		"licence":         true,
		"LICENSE.txt":     true,
		"LICENSE-MIT":     true,
		"COPYING.LESSER":  true,
		"NOTICE.md":       true,
		"PATENTS":         true,
		"license.go":      false,
		"license_test.go": false,
		"LICENSES":        false,
		"LICENSED.txt":    false,
		"README.md":       false,
	}
	for name, want := range tests {
		if got := isLicenceFile(name); got != want {
			t.Errorf("isLicenceFile(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestCollectSourcesFindsLicencesInRootAndPackageDirs(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "LICENSE"), "root licence\n")
	writeFile(t, filepath.Join(root, "NOTICE"), "root notice\n")
	writeFile(t, filepath.Join(root, "license.go"), "package x\n")
	writeFile(t, filepath.Join(root, "sub", "pkg", "COPYING"), "nested licence\n")
	writeFile(t, filepath.Join(root, "sub", "pkg", "x.go"), "package pkg\n")

	pkgs := []listPackage{
		{ImportPath: "example.com/m", Dir: root, Module: &listModule{Path: "example.com/m", Version: "v1.0.0", Dir: root}},
		{ImportPath: "example.com/m/sub/pkg", Dir: filepath.Join(root, "sub", "pkg"), Module: &listModule{Path: "example.com/m", Version: "v1.0.0", Dir: root}},
	}
	srcs, err := collectSources(pkgs, "/unused", "go1.27.5")
	if err != nil {
		t.Fatal(err)
	}
	if len(srcs) != 1 {
		t.Fatalf("got %d sources, want 1", len(srcs))
	}
	want := []string{"LICENSE", "NOTICE", "sub/pkg/COPYING"}
	if got := fileNames(srcs[0]); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("files = %v, want %v", got, want)
	}
	if string(srcs[0].Files[2].Text) != "nested licence\n" {
		t.Errorf("nested text = %q", srcs[0].Files[2].Text)
	}
}

func TestCollectSourcesFailsWithoutLicenceNamingModule(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "main.go"), "package x\n")
	pkgs := []listPackage{
		{ImportPath: "example.com/nolicence", Dir: root, Module: &listModule{Path: "example.com/nolicence", Version: "v1.2.3", Dir: root}},
	}
	_, err := collectSources(pkgs, "/unused", "go1.27.5")
	if err == nil || !strings.Contains(err.Error(), "example.com/nolicence@v1.2.3") {
		t.Fatalf("err = %v, want a failure naming the module", err)
	}
}

func TestCollectSourcesSkipsMainModule(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "main.go"), "package main\n")
	pkgs := []listPackage{
		{ImportPath: "example.com/app", Dir: root, Module: &listModule{Path: "example.com/app", Version: "", Dir: root, Main: true}},
	}
	srcs, err := collectSources(pkgs, "/unused", "go1.27.5")
	if err != nil {
		t.Fatalf("main module must not need a licence: %v", err)
	}
	if len(srcs) != 0 {
		t.Fatalf("got %d sources, want none", len(srcs))
	}
}

func TestCollectSourcesStandardLibrary(t *testing.T) {
	goroot := t.TempDir()
	writeFile(t, filepath.Join(goroot, "LICENSE"), "go licence\n")
	writeFile(t, filepath.Join(goroot, "PATENTS"), "go patents\n")
	writeFile(t, filepath.Join(goroot, "src", "net", "http", "server.go"), "package http\n")
	writeFile(t, filepath.Join(goroot, "src", "vendor", "golang.org", "x", "net", "LICENSE"), "vendored licence\n")
	writeFile(t, filepath.Join(goroot, "src", "vendor", "golang.org", "x", "net", "http2", "hpack", "h.go"), "package hpack\n")
	pkgs := []listPackage{
		{ImportPath: "net/http", Dir: filepath.Join(goroot, "src", "net", "http"), Standard: true},
		{ImportPath: "vendor/golang.org/x/net/http2/hpack", Dir: filepath.Join(goroot, "src", "vendor", "golang.org", "x", "net", "http2", "hpack"), Standard: true},
	}
	srcs, err := collectSources(pkgs, goroot, "go1.27.5")
	if err != nil {
		t.Fatal(err)
	}
	if len(srcs) != 1 || srcs[0].Path != stdPath || srcs[0].Version != "go1.27.5" {
		t.Fatalf("sources = %+v", srcs)
	}
	want := []string{"LICENSE", "PATENTS", "src/vendor/golang.org/x/net/LICENSE"}
	if got := fileNames(srcs[0]); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("files = %v, want %v", got, want)
	}
}

func TestRenderIsDeterministic(t *testing.T) {
	a := t.TempDir()
	b := t.TempDir()
	writeFile(t, filepath.Join(a, "LICENSE"), "licence a\n")
	writeFile(t, filepath.Join(b, "COPYING"), "licence b")
	pkgA := listPackage{ImportPath: "example.com/a", Dir: a, Module: &listModule{Path: "example.com/a", Version: "v1.0.0", Dir: a}}
	pkgB := listPackage{ImportPath: "example.com/b", Dir: b, Module: &listModule{Path: "example.com/b", Version: "v2.0.0", Dir: b}}

	render1 := renderOf(t, []listPackage{pkgA, pkgB})
	render2 := renderOf(t, []listPackage{pkgB, pkgA})
	if !bytes.Equal(render1, render2) {
		t.Fatal("output depends on the order of go list")
	}
	if !bytes.Contains(render1, []byte("--- COPYING\n\nlicence b\n")) {
		t.Errorf("missing text without final newline:\n%s", render1)
	}
	if bytes.Index(render1, []byte("Module:  example.com/a")) > bytes.Index(render1, []byte("Module:  example.com/b")) {
		t.Error("modules are not sorted by path")
	}
}

func renderOf(t *testing.T, pkgs []listPackage) []byte {
	t.Helper()
	srcs, err := collectSources(pkgs, "/unused", "go1.27.5")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := render(&buf, "title", srcs); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestDecodePackages(t *testing.T) {
	stream := `{"ImportPath":"a","Dir":"/x","Standard":true}
{"ImportPath":"b","Dir":"/y","Module":{"Path":"example.com/b","Version":"v1.0.0","Dir":"/mod/b"}}
`
	pkgs, err := decodePackages(strings.NewReader(stream))
	if err != nil {
		t.Fatal(err)
	}
	if len(pkgs) != 2 || !pkgs[0].Standard || pkgs[1].Module == nil || pkgs[1].Module.Path != "example.com/b" {
		t.Fatalf("pkgs = %+v", pkgs)
	}
	if _, err := decodePackages(strings.NewReader(`{"ImportPath":`)); err == nil {
		t.Fatal("truncated stream must fail")
	}
}

func TestLocateVendoredSetsModuleDirectory(t *testing.T) {
	root := t.TempDir()
	writeFile(t, filepath.Join(root, "vendor", "example.com", "lib", "LICENSE"), "vendored\n")
	writeFile(t, filepath.Join(root, "vendor", "example.com", "lib", "sub", "x.go"), "package sub\n")
	pkgs := []listPackage{
		{ImportPath: "example.com/lib/sub", Dir: filepath.Join(root, "vendor", "example.com", "lib", "sub"),
			Module: &listModule{Path: "example.com/lib", Version: "v1.0.0"}},
		{ImportPath: "example.com/app", Dir: root, Module: &listModule{Path: "example.com/app", Main: true}},
	}
	if err := locateVendored(pkgs, root); err != nil {
		t.Fatal(err)
	}
	if got, want := pkgs[0].Module.Dir, filepath.Join(root, "vendor", "example.com", "lib"); got != want {
		t.Fatalf("module dir = %q, want %q", got, want)
	}
	if pkgs[1].Module.Dir != "" {
		t.Errorf("main module must keep an empty directory, got %q", pkgs[1].Module.Dir)
	}
	srcs, err := collectSources(pkgs[:1], "/unused", "go1.27.5")
	if err != nil {
		t.Fatal(err)
	}
	if got := fileNames(srcs[0]); len(got) != 1 || got[0] != "LICENSE" {
		t.Fatalf("files = %v, want [LICENSE]", got)
	}
}
