package runner

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/quality"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/targets"
)

// lakeWithSource makes a hadoop catalog "lake" holding bench.src(id, email)
// with n rows, every fifth email null, and a second catalog "out" for targets.
func lakeWithSource(t *testing.T, n int) sources.Catalogs {
	t.Helper()
	dir := t.TempDir()
	cats := sources.Catalogs{
		"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"},
		"out":  {Kind: "hadoop", Warehouse: filepath.Join(dir, "out"), Access: "readwrite"},
	}
	f := frame.New([]frame.Field{{Name: "id", Kind: frame.KindInt}, {Name: "email", Kind: frame.KindString}})
	for i := 0; i < n; i++ {
		email := frame.Str("u@example.com")
		if i%5 == 0 {
			email = frame.NullOf(frame.KindString)
		}
		if err := f.Append([]frame.Value{frame.Int(int64(i)), email}); err != nil {
			t.Fatal(err)
		}
	}
	cat, _, err := cats.OpenForWrite(context.Background(), "lake")
	if err != nil {
		t.Fatal(err)
	}
	_, err = targets.WriteIceberg(context.Background(), cat, contract.Target{
		Table: "bench.src", Load: contract.Load{Mode: "append"},
	}, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	return cats
}

func srcBlock(q ...*quality.Spec) contract.Block {
	b := contract.Block{
		Name:   "df_src",
		Source: contract.Source{Kind: "iceberg", Catalog: "lake", Table: "bench.src"},
		Columns: []contract.Column{
			{Name: "id", Type: "bigint", Keep: true},
			{Name: "email", Type: "string", Keep: true},
		},
	}
	if len(q) > 0 {
		b.Quality = q[0]
	}
	return b
}

// Options.Ctx is documented as nil meaning context.Background; an Iceberg
// target used to hand the nil to iceberg-go, which panics.
func TestRunWithNilCtxWritesAnIcebergTarget(t *testing.T) {
	cats := lakeWithSource(t, 100)
	doc := gapsDoc("nil_ctx", []contract.Block{srcBlock()}, nil, []contract.Target{{
		Block: "df_src", Format: "iceberg", Catalog: "out", Table: "gold.copy", Load: contract.Load{Mode: "overwrite"},
	}})
	res, err := Run(doc, Options{Catalogs: cats, Ctx: nil})
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Targets) != 1 || res.Targets[0].RowCount != 100 {
		t.Fatalf("targets = %+v, want one with 100 rows", res.Targets)
	}
}
