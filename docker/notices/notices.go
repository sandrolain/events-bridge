package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
)

// listPackage is the part of the go list -json output that the notices use.
type listPackage struct {
	ImportPath string
	Dir        string
	Standard   bool
	Module     *listModule
}

type listModule struct {
	Path    string
	Version string
	Dir     string
	Main    bool
}

// licenceFile is a licence or notice file, named relative to the root of its source.
type licenceFile struct {
	Name string
	Text []byte
}

// source is a Go module, or the standard library, with the licence files found for it.
type source struct {
	Path    string
	Version string
	Files   []licenceFile
}

const stdPath = "std"

// denied extensions are source or data files whose names start with a licence stem.
var deniedExt = map[string]bool{
	".GO": true, ".C": true, ".H": true, ".S": true, ".JS": true, ".TS": true, ".MJS": true,
	".JSON": true, ".YAML": true, ".YML": true, ".SH": true, ".PY": true, ".RS": true,
}

// licenceStems are the names of licence files, matched case-insensitively. PATENTS is the
// patent grant that the Go project and golang.org/x modules ship next to their licence.
var licenceStems = []string{"LICENSE", "LICENCE", "COPYING", "NOTICE", "PATENTS"}

// isLicenceFile reports whether a file name is a licence or notice file, such as LICENSE,
// licence.txt, COPYING.LESSER or NOTICE.md.
func isLicenceFile(name string) bool {
	upper := strings.ToUpper(name)
	ext := ""
	if i := strings.LastIndexByte(upper, '.'); i > 0 {
		ext = upper[i:]
	}
	if deniedExt[ext] {
		return false
	}
	for _, stem := range licenceStems {
		rest, ok := strings.CutPrefix(upper, stem)
		if ok && (rest == "" || strings.ContainsRune(".-_", rune(rest[0]))) {
			return true
		}
	}
	return false
}

// listPackages runs go list -deps for the patterns in dir.
func listPackages(dir string, patterns []string) ([]listPackage, error) {
	cmd := exec.Command("go", append([]string{"list", "-deps", "-json"}, patterns...)...) //nolint:gosec // The patterns are the package list of the build.
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return nil, fmt.Errorf("go list: %w: %s", err, bytes.TrimSpace(exitErr.Stderr))
		}
		return nil, fmt.Errorf("go list: %w", err)
	}
	return decodePackages(bytes.NewReader(out))
}

// decodePackages reads the stream of JSON objects that go list -json writes.
func decodePackages(r io.Reader) ([]listPackage, error) {
	dec := json.NewDecoder(r)
	var pkgs []listPackage
	for {
		var p listPackage
		err := dec.Decode(&p)
		if errors.Is(err, io.EOF) {
			return pkgs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("decode go list output: %w", err)
		}
		pkgs = append(pkgs, p)
	}
}

// locateVendored sets the module directory of the vendored modules. go list leaves Module.Dir
// empty in vendor mode, so each module is read from vendor/<module path> under dir.
func locateVendored(pkgs []listPackage, dir string) error {
	root, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	for i := range pkgs {
		m := pkgs[i].Module
		if m == nil || m.Main || m.Dir != "" {
			continue
		}
		m.Dir = filepath.Join(root, "vendor", filepath.FromSlash(m.Path))
	}
	return nil
}

// goEnv returns GOROOT and the version of the toolchain that builds in dir.
func goEnv(dir string) (string, string, error) {
	cmd := exec.Command("go", "env", "-json", "GOROOT", "GOVERSION")
	cmd.Dir = dir
	out, err := cmd.Output()
	if err != nil {
		return "", "", fmt.Errorf("go env: %w", err)
	}
	var env struct {
		GOROOT    string
		GOVERSION string
	}
	if err := json.Unmarshal(out, &env); err != nil {
		return "", "", fmt.Errorf("decode go env: %w", err)
	}
	return env.GOROOT, env.GOVERSION, nil
}

// collectSources groups the linked packages by module and reads the licence files of each
// module root and of the directories between a linked package and that root. The main module
// is skipped. A source without any licence file fails the run and is named in the error.
func collectSources(pkgs []listPackage, goroot, goversion string) ([]source, error) {
	type group struct {
		source
		root    string
		pkgDirs map[string]bool
	}
	groups := map[string]*group{}
	get := func(path, version, root string) *group {
		key := path + "@" + version
		g, ok := groups[key]
		if !ok {
			g = &group{source: source{Path: path, Version: version}, root: root, pkgDirs: map[string]bool{}}
			groups[key] = g
		}
		return g
	}

	for _, p := range pkgs {
		switch {
		case p.Standard:
			get(stdPath, goversion, goroot).pkgDirs[p.Dir] = true
		case p.Module == nil:
			return nil, fmt.Errorf("package %s has no module", p.ImportPath)
		case p.Module.Main:
			continue
		case p.Module.Dir == "":
			return nil, fmt.Errorf("module %s@%s is not downloaded", p.Module.Path, p.Module.Version)
		default:
			get(p.Module.Path, p.Module.Version, p.Module.Dir).pkgDirs[p.Dir] = true
		}
	}

	var srcs []source
	var missing []string
	for _, g := range groups {
		dirs := licenceDirs(g.root, g.pkgDirs)
		for _, dir := range dirs {
			files, err := readLicenceFiles(g.root, dir)
			if err != nil {
				return nil, fmt.Errorf("module %s@%s: %w", g.Path, g.Version, err)
			}
			g.Files = append(g.Files, files...)
		}
		if len(g.Files) == 0 {
			missing = append(missing, g.Path+"@"+g.Version)
			continue
		}
		sort.Slice(g.Files, func(i, j int) bool { return g.Files[i].Name < g.Files[j].Name })
		srcs = append(srcs, g.source)
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return nil, fmt.Errorf("no licence or notice file for %s", strings.Join(missing, ", "))
	}
	sort.Slice(srcs, func(i, j int) bool {
		if srcs[i].Path != srcs[j].Path {
			return srcs[i].Path < srcs[j].Path
		}
		return srcs[i].Version < srcs[j].Version
	})
	return srcs, nil
}

// licenceDirs returns the sorted directories to search: the root and every directory from a
// linked package up to the root. Each directory appears once.
func licenceDirs(root string, pkgDirs map[string]bool) []string {
	seen := map[string]bool{}
	for d := range pkgDirs {
		for cur := d; !seen[cur]; cur = filepath.Dir(cur) {
			rel, err := filepath.Rel(root, cur)
			if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				break
			}
			seen[cur] = true
		}
	}
	seen[root] = true
	dirs := make([]string, 0, len(seen))
	for d := range seen {
		dirs = append(dirs, d)
	}
	sort.Strings(dirs)
	return dirs
}

// readLicenceFiles reads the licence files directly inside dir. Names are relative to root.
func readLicenceFiles(root, dir string) ([]licenceFile, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var files []licenceFile
	for _, e := range entries {
		if !isLicenceFile(e.Name()) {
			continue
		}
		path := filepath.Join(dir, e.Name())
		info, err := os.Stat(path)
		if err != nil {
			return nil, err
		}
		if info.IsDir() {
			continue
		}
		text, err := os.ReadFile(path) //nolint:gosec // The path is a file of a module directory that go list reported.
		if err != nil {
			return nil, err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return nil, err
		}
		files = append(files, licenceFile{Name: filepath.ToSlash(rel), Text: text})
	}
	return files, nil
}
