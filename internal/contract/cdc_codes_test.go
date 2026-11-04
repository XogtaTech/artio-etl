package contract_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/xogtatech/snook-etl/internal/cdc"
)

// TestContractCodesAreCatalogued: this package cannot import internal/cdc, so
// the CDC_ codes it raises are spelled here; each must be an entry in the
// catalogue (internal/cdc/errors.go), so the two cannot drift.
func TestContractCodesAreCatalogued(t *testing.T) {
	known := map[string]bool{}
	for _, c := range cdc.Catalogue {
		known[c.Code] = true
	}
	re := regexp.MustCompile(`(^|[^A-Za-z0-9_])(CDC_[A-Z_]+[A-Z])`)
	files, _ := filepath.Glob("*.go")
	fset := token.NewFileSet()
	found := 0
	for _, path := range files {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				s, _ := strconv.Unquote(lit.Value)
				for _, m := range re.FindAllStringSubmatch(s, -1) {
					found++
					if !known[m[2]] {
						t.Errorf("%s: %s is not in the cdc error catalogue", fset.Position(lit.Pos()), m[2])
					}
				}
			}
			return true
		})
	}
	if found == 0 {
		t.Error("found no CDC_ codes in the contract package; the scan is broken")
	}
}
