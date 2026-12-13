package runner

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// A block that builds a struct or a zipped array needs no declared output
// type: the planner derives the fields from the operands.
func TestStructPlansWithoutADeclaredType(t *testing.T) {
	cols := []contract.Column{
		{Name: "a", Type: "bigint", Keep: true, Transform: &contract.Transform{Fn: "struct", Args: []contract.Arg{colArg("b")}}},
		{Name: "b", Type: "string"},
	}
	fields, err := execute.ProjectedFields(cols)
	if err != nil {
		t.Fatal(err)
	}
	f := fields[0]
	if f.Kind != frame.KindStruct || len(f.Child) != 2 ||
		f.Child[0].Name != "a" || f.Child[0].Kind != frame.KindInt ||
		f.Child[1].Name != "b" || f.Child[1].Kind != frame.KindString {
		t.Fatalf("declared %+v", f)
	}
	in := []frame.Field{{Name: "a", Kind: frame.KindInt}, {Name: "b", Kind: frame.KindString}}
	p, err := execute.NewProjection(in, cols)
	if err != nil {
		t.Fatal(err)
	}
	fr := frame.New(in)
	_ = fr.Append([]frame.Value{frame.Int(1), frame.Str("x")})
	out, err := p.Apply(fr)
	if err != nil {
		t.Fatal(err)
	}
	if got := out.Col(0).ChildFields(); len(got) != 2 || got[0].Name != "a" || got[1].Name != "b" {
		t.Fatalf("column fields %+v", got)
	}
}
