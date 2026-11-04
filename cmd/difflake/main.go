// Command difflake writes small Iceberg tables into a hadoop catalog from a
// JSON description, so scripts/engine_diff.py can give snook-etl the same
// inputs it gives the PySpark engine for a document that has no generator of
// its own (the shared examples, whose sources are a Oracle database and a
// copybook file that neither engine can reach from a test).
//
//	difflake -spec spec.json
//
//	{
//	  "warehouse": "/tmp/lake",
//	  "tables": [{
//	    "name": "bench.orders",
//	    "columns": [{"name": "order_id", "type": "bigint"}, {"name": "amount", "type": "decimal(18,2)"}],
//	    "rows": [[1, "10.50"], [2, null]]
//	  }]
//	}
//
// Types: bigint, int, double, string, boolean, date, timestamp, decimal(p,s).
// A decimal, a date (YYYY-MM-DD) and a timestamp (RFC 3339) are written as
// JSON strings so no precision is lost on the way in (a timestamp with no zone
// is UTC). Each table is written by
// one append, which is what lets the other side read its data files directly.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/big"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	icecatalog "github.com/apache/iceberg-go/catalog"
	icetable "github.com/apache/iceberg-go/table"

	"github.com/xogtatech/snook-etl/internal/sources"
)

type column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

type table struct {
	Name    string   `json:"name"`
	Columns []column `json:"columns"`
	Rows    [][]any  `json:"rows"`
}

type spec struct {
	Warehouse string  `json:"warehouse"`
	Tables    []table `json:"tables"`
}

func main() {
	path := flag.String("spec", "", "JSON description of the tables")
	flag.Parse()
	raw, err := os.ReadFile(*path)
	if err != nil {
		fatal(err)
	}
	var s spec
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.UseNumber()
	if err := dec.Decode(&s); err != nil {
		fatal(err)
	}
	if err := os.MkdirAll(s.Warehouse, 0o755); err != nil {
		fatal(err)
	}
	ctx := context.Background()
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: s.Warehouse, Access: "readwrite"}}
	cat, _, err := cats.OpenForWrite(ctx, "lake")
	if err != nil {
		fatal(err)
	}
	made := map[string]bool{}
	for _, t := range s.Tables {
		ident := strings.Split(t.Name, ".")
		if len(ident) != 2 {
			fatal(fmt.Errorf("table %q is not namespace.table", t.Name))
		}
		if !made[ident[0]] {
			if err := cat.CreateNamespace(ctx, icetable.Identifier{ident[0]}, nil); err != nil {
				fatal(err)
			}
			made[ident[0]] = true
		}
		if err := write(ctx, cat, ident, t); err != nil {
			fatal(fmt.Errorf("%s: %w", t.Name, err))
		}
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "difflake:", err)
	os.Exit(1)
}

type kind struct {
	ice   iceberg.Type
	arrow arrow.DataType
}

func kindOf(name string) (kind, error) {
	t := strings.ToLower(strings.TrimSpace(name))
	switch {
	case t == "bigint" || t == "long":
		return kind{iceberg.PrimitiveTypes.Int64, arrow.PrimitiveTypes.Int64}, nil
	case t == "int" || t == "integer":
		return kind{iceberg.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32}, nil
	case t == "double":
		return kind{iceberg.PrimitiveTypes.Float64, arrow.PrimitiveTypes.Float64}, nil
	case t == "string":
		return kind{iceberg.PrimitiveTypes.String, arrow.BinaryTypes.String}, nil
	case t == "boolean":
		return kind{iceberg.PrimitiveTypes.Bool, arrow.FixedWidthTypes.Boolean}, nil
	case t == "date":
		return kind{iceberg.PrimitiveTypes.Date, arrow.FixedWidthTypes.Date32}, nil
	case t == "timestamp":
		return kind{iceberg.PrimitiveTypes.TimestampTz, arrow.FixedWidthTypes.Timestamp_us}, nil
	case strings.HasPrefix(t, "decimal(") && strings.HasSuffix(t, ")"):
		ps := strings.Split(t[len("decimal("):len(t)-1], ",")
		if len(ps) != 2 {
			break
		}
		p, e1 := strconv.Atoi(strings.TrimSpace(ps[0]))
		sc, e2 := strconv.Atoi(strings.TrimSpace(ps[1]))
		if e1 != nil || e2 != nil {
			break
		}
		return kind{iceberg.DecimalTypeOf(p, sc), &arrow.Decimal128Type{Precision: int32(p), Scale: int32(sc)}}, nil
	}
	return kind{}, fmt.Errorf("unsupported type %q", name)
}

func write(ctx context.Context, cat icecatalog.Catalog, ident []string, t table) error {
	fields := make([]iceberg.NestedField, len(t.Columns))
	afields := make([]arrow.Field, len(t.Columns))
	kinds := make([]kind, len(t.Columns))
	for i, c := range t.Columns {
		k, err := kindOf(c.Type)
		if err != nil {
			return err
		}
		kinds[i] = k
		fields[i] = iceberg.NestedField{ID: i + 1, Name: c.Name, Type: k.ice}
		afields[i] = arrow.Field{Name: c.Name, Type: k.arrow, Nullable: true}
	}
	as := arrow.NewSchema(afields, nil)
	tbl, err := cat.CreateTable(ctx, icetable.Identifier(ident), iceberg.NewSchema(0, fields...))
	if err != nil {
		return err
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	defer b.Release()
	for r, row := range t.Rows {
		if len(row) != len(t.Columns) {
			return fmt.Errorf("row %d has %d cells for %d columns", r, len(row), len(t.Columns))
		}
		for i, cell := range row {
			if err := appendCell(b.Field(i), t.Columns[i].Type, cell); err != nil {
				return fmt.Errorf("row %d column %s: %w", r, t.Columns[i].Name, err)
			}
		}
	}
	rec := b.NewRecord()
	defer rec.Release()
	rdr, err := array.NewRecordReader(as, []arrow.Record{rec})
	if err != nil {
		return err
	}
	defer rdr.Release()
	txn := tbl.NewTransaction()
	if err := txn.Append(ctx, rdr, nil); err != nil {
		return err
	}
	_, err = txn.Commit(ctx)
	return err
}

func appendCell(b array.Builder, typ string, cell any) error {
	if cell == nil {
		b.AppendNull()
		return nil
	}
	switch bb := b.(type) {
	case *array.Int64Builder:
		n, err := integer(cell)
		bb.Append(n)
		return err
	case *array.Int32Builder:
		n, err := integer(cell)
		bb.Append(int32(n))
		return err
	case *array.Float64Builder:
		f, err := strconv.ParseFloat(fmt.Sprint(cell), 64)
		bb.Append(f)
		return err
	case *array.StringBuilder:
		bb.Append(fmt.Sprint(cell))
		return nil
	case *array.BooleanBuilder:
		v, ok := cell.(bool)
		if !ok {
			return fmt.Errorf("%v is not a boolean", cell)
		}
		bb.Append(v)
		return nil
	case *array.Date32Builder:
		d, err := time.Parse("2006-01-02", fmt.Sprint(cell))
		bb.Append(arrow.Date32FromTime(d))
		return err
	case *array.TimestampBuilder:
		var ts time.Time
		var err error
		for _, layout := range []string{time.RFC3339Nano, "2006-01-02T15:04:05", "2006-01-02 15:04:05"} {
			if ts, err = time.Parse(layout, fmt.Sprint(cell)); err == nil {
				break
			}
		}
		bb.Append(arrow.Timestamp(ts.UnixMicro()))
		return err
	case *array.Decimal128Builder:
		dt := bb.Type().(*arrow.Decimal128Type)
		r, ok := new(big.Rat).SetString(fmt.Sprint(cell))
		if !ok {
			return fmt.Errorf("%v is not a decimal", cell)
		}
		scaled := new(big.Rat).Mul(r, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(dt.Scale)), nil)))
		if !scaled.IsInt() {
			return fmt.Errorf("%v has more than %d decimal places", cell, dt.Scale)
		}
		n := scaled.Num()
		bb.Append(decimal128.FromBigInt(n))
		return nil
	}
	return fmt.Errorf("no builder for %s", typ)
}

func integer(cell any) (int64, error) {
	return strconv.ParseInt(fmt.Sprint(cell), 10, 64)
}
