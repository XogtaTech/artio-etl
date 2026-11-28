package cdc

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// codeInLiteral finds a CDC_ code in a string, not an environment variable
// that merely contains one (ARTIO_CDC_PG_URL).
var codeInLiteral = regexp.MustCompile(`(^|[^A-Za-z0-9_])CDC_[A-Z]`)

// TestNoCodeLiteralsOutsideCatalogue keeps errors.go the one place a CDC_ code
// is spelled. internal/contract (which this package imports, so cannot import)
// and internal/envelope (prose about the contract) are the two exceptions;
// TestContractCodesAreCatalogued in the contract package covers the first.
func TestNoCodeLiteralsOutsideCatalogue(t *testing.T) {
	root := filepath.Join("..", "..")
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if rel == ".git" || rel == "internal/contract" || rel == "internal/envelope" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || rel == "internal/cdc/errors.go" {
			return nil
		}
		f, perr := parser.ParseFile(fset, path, nil, 0)
		if perr != nil {
			t.Errorf("%s: %v", rel, perr)
			return nil
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if s, err := strconv.Unquote(lit.Value); err == nil && codeInLiteral.MatchString(s) {
					t.Errorf("%s: string literal holds a CDC_ code; use the constant from internal/cdc/errors.go: %s",
						fset.Position(lit.Pos()), lit.Value)
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// TestCatalogueIsComplete checks every constant has exactly one entry with a
// meaning, and the codes are distinct.
func TestCatalogueIsComplete(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "errors.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	declared := map[string]string{} // code -> const name
	ast.Inspect(f, func(n ast.Node) bool {
		vs, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for i, name := range vs.Names {
			if !strings.HasPrefix(name.Name, "Err") || i >= len(vs.Values) {
				continue
			}
			if lit, ok := vs.Values[i].(*ast.BasicLit); ok {
				code, _ := strconv.Unquote(lit.Value)
				if prev, dup := declared[code]; dup {
					t.Errorf("%s and %s are both %s", prev, name.Name, code)
				}
				declared[code] = name.Name
			}
		}
		return true
	})
	listed := map[string]bool{}
	for _, c := range Catalogue {
		if listed[c.Code] {
			t.Errorf("%s is catalogued twice", c.Code)
		}
		listed[c.Code] = true
		if strings.TrimSpace(c.Meaning) == "" {
			t.Errorf("%s has no meaning", c.Code)
		}
		if _, ok := declared[c.Code]; !ok {
			t.Errorf("%s is catalogued but is not a constant", c.Code)
		}
	}
	for code, name := range declared {
		if !listed[code] {
			t.Errorf("%s (%s) has no catalogue entry", name, code)
		}
	}
	if len(declared) != len(Catalogue) {
		t.Errorf("%d constants, %d catalogue entries", len(declared), len(Catalogue))
	}
}
