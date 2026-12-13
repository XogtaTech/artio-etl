package runner

import (
	"fmt"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

func genBlock(mutate func(*contract.Block)) contract.Block {
	b := contract.Block{
		Name:   "ev",
		Source: contract.Source{Kind: "iceberg", Catalog: "lake", Table: "p.ev"},
		Columns: []contract.Column{
			{Name: "id", Type: "bigint", Keep: true},
			{Name: "tags", Type: "array<string>", Keep: true},
		},
		Generator: &contract.Generator{Fn: "explode", Column: "tags", As: []string{"tag"}, DropInput: true},
	}
	if mutate != nil {
		mutate(&b)
	}
	return b
}

func genDoc(b contract.Block, joinFilters ...string) *contract.Document {
	d := &contract.Document{Version: "1.7", Pipeline: contract.Pipeline{
		Name: "g", Blocks: []contract.Block{b},
		Targets: []contract.Target{{Block: b.Name, Table: "out", Load: contract.Load{Mode: "overwrite"}}},
	}}
	if len(joinFilters) > 0 {
		d.Pipeline.Joins = []contract.Join{{Name: "j", Left: b.Name, Type: "passthrough", Filters: joinFilters}}
		d.Pipeline.Targets[0].Block = "j"
	}
	return d
}

// The block's own filters split: the ones naming only source columns are still
// the source's, the ones naming a generated column run after the expansion.
func TestAGeneratorSplitsTheBlocksFilters(t *testing.T) {
	b := genBlock(func(b *contract.Block) { b.Filters = []string{"id > 3", "tag = 'a'", "id < 9 AND tag <> 'b'"} })
	pl, err := plan.Build(genDoc(b), false)
	if err != nil {
		t.Fatal(err)
	}
	gp := pl.Gen["ev"]
	if fmt.Sprint(gp.SourceFilters) != "[id > 3]" {
		t.Errorf("source filters %v, want only the one on id", gp.SourceFilters)
	}
	if len(gp.PostFilters) != 2 {
		t.Errorf("post filters %v", gp.PostFilters)
	}
	if got := frame.Field(pl.Schema["ev"][1]).Name; got != "tag" || len(pl.Schema["ev"]) != 2 {
		t.Errorf("schema %+v", pl.Schema["ev"])
	}
}

// Like a window rank, a generated column has nothing at the source: a
// downstream predicate on it must stay in the engine, while one on a column
// that merely repeats still reaches the scan.
func TestAFilterOnAGeneratedColumnIsNotPushedToTheSource(t *testing.T) {
	pl, err := plan.Build(genDoc(genBlock(nil), "tag = 'a'", "id > 0"), false)
	if err != nil {
		t.Fatal(err)
	}
	pushed := pl.Pushed["ev"]
	found := false
	for _, c := range pushed {
		if strings.Contains(c, "tag") {
			t.Errorf("a predicate on a generated column was pushed to the source: %q", c)
		}
		if strings.Contains(c, "id") {
			found = true
		}
	}
	if !found {
		t.Errorf("the predicate on the repeated column was not pushed: %v", pushed)
	}
}

func TestAGeneratorIsRefusedAtPlanTime(t *testing.T) {
	for _, c := range []struct {
		name, want string
		mutate     func(*contract.Block)
	}{
		{"a scalar", "DATATYPE_MISMATCH", func(b *contract.Block) { b.Generator.Column = "id" }},
		{"inline of strings", "DATATYPE_MISMATCH", func(b *contract.Block) { b.Generator.Fn = "inline" }},
		{"two aliases", "UDTF_ALIAS_NUMBER_MISMATCH", func(b *contract.Block) { b.Generator.As = []string{"a", "b"} }},
		{"a name already taken", "DUPLICATE_COLUMN", func(b *contract.Block) { b.Generator.As = []string{"id"} }},
		{"a filter on a dropped column", "COLUMN_NOT_FOUND", func(b *contract.Block) {
			b.Filters = []string{"tags IS NOT NULL AND tag = 'a'"}
		}},
		{"a window beside it", "GENERATOR_WITH_WINDOW", func(b *contract.Block) {
			b.Columns = append(b.Columns, contract.Column{Name: "id", Alias: "rn", Type: "bigint", Keep: true,
				Transform: &contract.Transform{Fn: "row_number", Window: &contract.Window{
					OrderBy: []contract.WindowOrder{{Column: "id"}}}}})
		}},
	} {
		_, err := plan.Build(genDoc(genBlock(c.mutate)), false)
		if err == nil || !strings.HasPrefix(err.Error(), c.want+":") {
			t.Errorf("%s: got %v, want %s", c.name, err, c.want)
		}
	}
}

// A generator is batch-local: any way of cutting the input into batches gives
// the whole-frame answer, limit and post-expansion filter included.
func TestAGeneratorStreamedEqualsAGeneratorWhole(t *testing.T) {
	in := frame.New([]frame.Field{{Name: "id", Kind: frame.KindInt}, frame.FieldFromContract("tags", "array<string>")})
	for i := 0; i < 400; i++ {
		in.Col(0).Append(frame.Int(int64(i)))
		switch i % 5 {
		case 0:
			in.Col(1).AppendNull()
		case 1:
			in.Col(1).AppendList([]frame.Value{})
		default:
			vals := make([]frame.Value, i%4+1)
			for j := range vals {
				vals[j] = frame.Str(fmt.Sprintf("t%d", (i+j)%6))
			}
			in.Col(1).AppendList(vals)
		}
	}
	lim := 700
	for _, fn := range []string{"explode", "explode_outer", "posexplode", "posexplode_outer"} {
		as := []string{"tag"}
		if strings.HasPrefix(fn, "pos") {
			as = []string{"p", "tag"}
		}
		b := genBlock(func(b *contract.Block) {
			b.Generator.Fn, b.Generator.As = fn, as
			b.Filters = []string{"id > 5", "tag <> 't3'"}
			b.Limit = &lim
		})
		whole, err := execute.ApplyBlock(in, b, 0)
		if err != nil {
			t.Fatal(err)
		}
		if whole.NumRows() == 0 || whole.NumRows() > lim {
			t.Fatalf("%s: %d rows", fn, whole.NumRows())
		}
		for _, n := range []int{1, 3, 64, 399} {
			cut, err := execute.ApplyBlock(in, b, n)
			if err != nil {
				t.Fatal(err)
			}
			if cut.NumRows() != whole.NumRows() {
				t.Fatalf("%s batches of %d: %d rows, whole %d", fn, n, cut.NumRows(), whole.NumRows())
			}
			for r := 0; r < whole.NumRows(); r++ {
				for c := 0; c < whole.NumCols(); c++ {
					if fmt.Sprint(whole.At(r, c)) != fmt.Sprint(cut.At(r, c)) || whole.IsNull(r, c) != cut.IsNull(r, c) {
						t.Fatalf("%s batches of %d: row %d col %d differ", fn, n, r, c)
					}
				}
			}
		}
	}
}

// The limit counts generated rows, and reading stops once it is met.
func TestAGeneratorLimitCountsGeneratedRowsAndStopsReading(t *testing.T) {
	read := 0
	src := func(yield func(*frame.Frame, error) bool) {
		for i := 0; i < 100; i++ {
			f := frame.New([]frame.Field{{Name: "id", Kind: frame.KindInt}, frame.FieldFromContract("tags", "array<string>")})
			f.Col(0).Append(frame.Int(int64(i)))
			f.Col(1).AppendList([]frame.Value{frame.Str("a"), frame.Str("b"), frame.Str("c")})
			read++
			if !yield(f, nil) {
				return
			}
		}
	}
	lim := 5
	b := genBlock(func(b *contract.Block) { b.Limit = &lim })
	gp, err := execute.PlanGenerator(b)
	if err != nil {
		t.Fatal(err)
	}
	_, out, err := execute.BlockStream([]frame.Field{{Name: "id", Kind: frame.KindInt}, frame.FieldFromContract("tags", "array<string>")}, src, b, gp)
	if err != nil {
		t.Fatal(err)
	}
	n, err := frame.Rows(out)
	if err != nil || n != 5 {
		t.Fatalf("rows %d err %v", n, err)
	}
	if read != 2 {
		t.Errorf("read %d input batches for 5 generated rows from 3-element arrays; want 2", read)
	}
}
