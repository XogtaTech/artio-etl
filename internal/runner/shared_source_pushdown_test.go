package runner

import (
	"context"
	"encoding/csv"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// writeKeyedTable writes an Iceberg table of (idName, cust_id) rows, where a
// negative cust_id stands for a null key.
func writeKeyedTable(t *testing.T, cats sources.Catalogs, table, idName string, ids, keys []int64) {
	t.Helper()
	ctx := context.Background()
	cat, _, err := cats.OpenForWrite(ctx, "lake")
	if err != nil {
		t.Fatal(err)
	}
	_ = cat.CreateNamespace(ctx, icetable.Identifier{"p"}, nil)
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: idName, Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "cust_id", Type: iceberg.PrimitiveTypes.Int64},
	)
	as := arrow.NewSchema([]arrow.Field{
		{Name: idName, Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "cust_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	for i := range ids {
		b.Field(0).(*array.Int64Builder).Append(ids[i])
		if keys[i] < 0 {
			b.Field(1).(*array.Int64Builder).AppendNull()
		} else {
			b.Field(1).(*array.Int64Builder).Append(keys[i])
		}
	}
	rec := b.NewRecord()
	b.Release()
	defer rec.Release()
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"p", table}, schema)
	if err != nil {
		t.Fatal(err)
	}
	rdr, err := array.NewRecordReader(as, []arrow.Record{rec})
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Release()
	txn := tbl.NewTransaction()
	if err := txn.Append(ctx, rdr, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
}

// targetIDs reads the first column of every file one target wrote.
func targetIDs(t *testing.T, res *Result, dir, table string) []int64 {
	t.Helper()
	var ids []int64
	found := false
	for _, w := range res.Targets {
		if w.Table != table {
			continue
		}
		found = true
		for _, f := range w.Files {
			if !filepath.IsAbs(f) {
				f = filepath.Join(dir, f)
			}
			fh, err := os.Open(f)
			if err != nil {
				t.Fatal(err)
			}
			recs, err := csv.NewReader(fh).ReadAll()
			fh.Close()
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range recs[1:] {
				id, err := strconv.ParseInt(r[0], 10, 64)
				if err != nil {
					t.Fatal(err)
				}
				ids = append(ids, id)
			}
		}
	}
	if !found {
		t.Fatalf("no target wrote %s: %+v", table, res.Targets)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// One source block read by a target and by an inner join. The join drops the
// null-keyed rows, and the planner may infer `cust_id IS NOT NULL` from that —
// but only for the join's own input. Pushed into the block's read, it pruned
// the scan both consumers share, and the target silently lost every row whose
// key was null. The same holds for a filter a passthrough declares over a
// block another consumer also reads.
func TestAJoinsPushdownDoesNotPruneASourceAnotherConsumerReads(t *testing.T) {
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(t.TempDir(), "lake"), Access: "readwrite"}}
	if err := os.MkdirAll(cats["lake"].Warehouse, 0o755); err != nil {
		t.Fatal(err)
	}
	// Orders 0..19; every fourth has a null customer. Customers 0..4.
	var orderIDs, orderKeys []int64
	for i := int64(0); i < 20; i++ {
		orderIDs = append(orderIDs, i)
		if i%4 == 1 {
			orderKeys = append(orderKeys, -1)
		} else {
			orderKeys = append(orderKeys, i%7)
		}
	}
	writeKeyedTable(t, cats, "orders", "id", orderIDs, orderKeys)
	writeKeyedTable(t, cats, "customers", "tier", []int64{100, 101, 102, 103, 104}, []int64{0, 1, 2, 3, 4})

	var all, joined, bigOrders []int64
	for i, id := range orderIDs {
		all = append(all, id)
		if k := orderKeys[i]; k >= 0 && k <= 4 {
			joined = append(joined, id)
		}
		if id > 10 {
			bigOrders = append(bigOrders, id)
		}
	}

	block := func(name, idName string) contract.Block {
		return contract.Block{
			Name:    name,
			Source:  contract.Source{Kind: "iceberg", Catalog: "lake", Table: "p." + name},
			Columns: []contract.Column{col(idName, "bigint"), col("cust_id", "bigint")},
		}
	}
	ordersCustomers := []contract.Block{block("orders", "id"), block("customers", "tier")}
	inner := contract.Join{Name: "joined", Left: "orders", Right: "customers", Type: "inner",
		Using: []string{"cust_id"}}

	cases := []struct {
		name    string
		joins   []contract.Join
		targets []contract.Target
		want    map[string][]int64
	}{
		{
			name:    "target and inner join",
			joins:   []contract.Join{inner},
			targets: []contract.Target{target("orders", "out.raw"), target("joined", "out.joined")},
			want:    map[string][]int64{"out.raw": all, "out.joined": joined},
		},
		{
			name:    "target declared first, join reads a passthrough of the block",
			joins:   []contract.Join{{Name: "staged", Left: "orders", Type: "passthrough"}, {Name: "joined", Left: "staged", Right: "customers", Type: "inner", Using: []string{"cust_id"}}},
			targets: []contract.Target{target("staged", "out.raw"), target("joined", "out.joined")},
			want:    map[string][]int64{"out.raw": all, "out.joined": joined},
		},
		{
			name: "target and filtering passthrough",
			joins: []contract.Join{inner,
				{Name: "big", Left: "orders", Type: "passthrough", Filters: []string{"id > 10"}}},
			targets: []contract.Target{target("orders", "out.raw"), target("joined", "out.joined"), target("big", "out.big")},
			want:    map[string][]int64{"out.raw": all, "out.joined": joined, "out.big": bigOrders},
		},
	}
	for ci, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			doc := &contract.Document{Version: "1.4", Pipeline: contract.Pipeline{
				Name: "shared_" + strconv.Itoa(ci), Blocks: ordersCustomers, Joins: c.joins, Targets: c.targets,
			}}
			pl, err := plan.Build(doc, false)
			if err != nil {
				t.Fatal(err)
			}
			if got := pl.Pushed["orders"]; len(got) > 0 {
				t.Errorf("the shared orders read was given %v; it is not one consumer's to prune", got)
			}
			out := t.TempDir()
			res, err := Run(doc, Options{Catalogs: cats, Warehouse: out, Format: "csv"})
			if err != nil || res.Status != "succeeded" {
				t.Fatalf("run: %v %+v", err, res.Failure)
			}
			for table, want := range c.want {
				if got := targetIDs(t, res, out, table); fmt.Sprint(got) != fmt.Sprint(want) {
					t.Errorf("%s wrote ids %v, want %v", table, got, want)
				}
			}
		})
	}

	// The inference itself still stands where the join is the block's only
	// reader: there the null-keyed rows are never read at all.
	doc := &contract.Document{Version: "1.4", Pipeline: contract.Pipeline{
		Name: "sole_reader", Blocks: ordersCustomers, Joins: []contract.Join{inner},
		Targets: []contract.Target{target("joined", "out.joined")},
	}}
	pl, err := plan.Build(doc, false)
	if err != nil {
		t.Fatal(err)
	}
	if !mentions(pl.Pushed["orders"], "cust_id IS NOT NULL") {
		t.Errorf("a sole-reader inner join no longer prunes its input's null keys: %v", pl.Pushed["orders"])
	}
}
