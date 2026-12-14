package runner

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// struct(col) names its field after the owning column's source name, as
// Spark's struct(a) does, not after the alias.
func TestAStructTransformNamesItsFieldAfterTheOwningColumn(t *testing.T) {
	in := frame.New([]frame.Field{{Name: "a", Kind: frame.KindInt}})
	in.Col(0).Append(frame.Int(7))
	b := contract.Block{Name: "b", Columns: []contract.Column{
		{Name: "a", Type: "struct<a bigint>", Alias: "packed", Keep: true,
			Transform: &contract.Transform{Fn: "struct"}},
	}}
	out, err := execute.ApplyBlock(in, b, 0)
	if err != nil {
		t.Fatal(err)
	}
	cf := out.Col(0).ChildFields()
	if len(cf) != 1 || cf[0].Name != "a" {
		t.Fatalf("struct fields %+v, want one named a", cf)
	}
}
