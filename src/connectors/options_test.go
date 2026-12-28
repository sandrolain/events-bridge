package connectors

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// TestConnectorOptionNames keeps option names consistent. It reads the source files because connectors
// are main packages, which a test cannot import.
func TestConnectorOptionNames(t *testing.T) {
	// These options count entries or frames, not bytes.
	counts := map[string]bool{"batchSize": true, "cacheSize": true, "maxCallStackSize": true}
	checked := 0
	for _, root := range []string{".", "../common"} {
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return err
			}
			files := token.NewFileSet()
			file, err := parser.ParseFile(files, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			ast.Inspect(file, func(node ast.Node) bool {
				field, ok := node.(*ast.Field)
				if !ok || field.Tag == nil {
					return true
				}
				tag, err := strconv.Unquote(field.Tag.Value)
				if err != nil {
					t.Errorf("%s: %v", files.Position(field.Pos()), err)
					return true
				}
				name, _, _ := strings.Cut(reflect.StructTag(tag).Get("mapstructure"), ",")
				if name == "" || name == "-" {
					return true
				}
				checked++
				position := files.Position(field.Pos())
				if strings.HasSuffix(name, "Size") && !counts[name] {
					t.Errorf("%s: option %q: byte limits end in Bytes", position, name)
				}
				if name == "envs" || name == "environment" {
					t.Errorf("%s: option %q: environment variables use env", position, name)
				}
				if name == "env" {
					if _, ok := field.Type.(*ast.MapType); !ok {
						t.Errorf("%s: option env must be a map", position)
					}
				}
				if strings.HasPrefix(name, "tls") && strings.HasSuffix(name, "File") {
					t.Errorf("%s: option %q: TLS files belong to the tls section", position, name)
				}
				return true
			})
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if checked < 300 {
		t.Fatalf("checked %d options, want at least 300", checked)
	}
}
