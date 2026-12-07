package targets

import (
	"fmt"
	"strings"
	"testing"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"

	"github.com/xogtatech/artio-etl/internal/frame"
)

func keyedFrame(t *testing.T, n int, composite bool) *frame.Frame {
	t.Helper()
	fields := []frame.Field{{Name: "id", Kind: frame.KindInt}}
	if composite {
		fields = append(fields, frame.Field{Name: "region", Kind: frame.KindString})
	}
	f := frame.New(fields)
	for i := 0; i < n; i++ {
		row := []frame.Value{frame.Int(int64(i))}
		if composite {
			row = append(row, frame.Str(fmt.Sprintf("r%d", i%7)))
		}
		if err := f.Append(row); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func TestKeyFilterSingleKeyIsOneIn(t *testing.T) {
	expr, err := keyFilter(keyedFrame(t, 5, false), MergeSpec{Keys: []string{"id"}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(expr.String(), "In(") && !strings.Contains(expr.String(), "In(") {
		t.Fatalf("a single-column key should be one IN, got %s", expr)
	}
}

// Ten million rows overflowed the stack as an OR chain; a balanced tree is
// twenty-odd frames deep at that size, and a bind walks the whole thing.
func TestKeyFilterCompositeIsBalancedAndBinds(t *testing.T) {
	n := 200_000
	expr, err := keyFilter(keyedFrame(t, n, true), MergeSpec{Keys: []string{"id", "region"}})
	if err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "region", Type: iceberg.PrimitiveTypes.String})
	if _, err := iceberg.BindExpr(schema, expr, true); err != nil {
		t.Fatalf("bind: %v", err)
	}
	if d := depth(expr); d > 40 {
		t.Fatalf("expression depth %d for %d terms; a balanced tree is logarithmic", d, n)
	}
}

// depth follows the leftmost path of the expression's rendering: a chain of
// n terms is n deep along it, a balanced tree about log2(n).
func depth(e iceberg.BooleanExpression) int {
	s, d := e.String(), 0
	for {
		switch {
		case strings.HasPrefix(s, "Or(left="):
			s = strings.TrimPrefix(s, "Or(left=")
		case strings.HasPrefix(s, "And(left="):
			s = strings.TrimPrefix(s, "And(left=")
		default:
			return d
		}
		d++
	}
}
