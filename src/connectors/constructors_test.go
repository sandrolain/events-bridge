package connectors

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

// The bridge looks constructors up by name in each plugin, so a misnamed configuration
// constructor only fails when the plugin is loaded.
func TestPluginsExportTheirConfigConstructors(t *testing.T) {
	dirs, err := filepath.Glob("*")
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range dirs {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		functions := map[string]bool{}
		for _, path := range files {
			if strings.HasSuffix(path, "_test.go") {
				continue
			}
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			if file.Name.Name != "main" {
				continue
			}
			for _, decl := range file.Decls {
				if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil {
					functions[fn.Name.Name] = true
				}
			}
		}
		for constructor, config := range map[string]string{
			NewSourceMethodName:          NewSourceConfigName,
			NewRunnerMethodName:          NewRunnerConfigName,
			NewFunctionManagerMethodName: NewRunnerConfigName,
			NewServiceMethodName:         NewServiceConfigName,
			NewBuildSourceMethodName:     NewBuildSourceConfigName,
		} {
			if functions[constructor] && !functions[config] {
				t.Errorf("%s exports %s without %s", dir, constructor, config)
			}
		}
	}
}
