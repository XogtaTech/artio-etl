// Command difflake writes small Iceberg tables into a hadoop catalog from a
// JSON description, so scripts/engine_diff.py can give artio-etl the same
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
//
// Two more modes serve the multi-batch merge differential:
//
//	difflake -dump  -warehouse DIR -table ns.t
//	difflake -apply -document doc.json -in-warehouse DIR -in-table ns.t -warehouse OUT -batch N
//
// -dump reads a table back through artio-etl's own reader (deletes applied) and
// prints {"columns": [{"name", "type"}], "rows": [[...]]} in the encoding the
// input spec uses, so a table written by artio-etl can be compared with one
// written by Spark without either engine reading its own output. -apply is the
// cdc sink: `artio-etl run` refuses a cdc load (CDC_REQUIRES_SERVE) and a
// stream needs a live source, so a batch of changes read from an input table is
// handed to the same targets.CDCSink that `serve` hands its batches to.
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
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icecatalog "github.com/xogtatech/artio-ingest/third_party/iceberg-go/catalog"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/targets"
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
	dump := flag.Bool("dump", false, "print a table's rows as JSON (with -warehouse and -table)")
	apply := flag.Bool("apply", false, "apply a batch of changes to a cdc target (see the package comment)")
	warehouse := flag.String("warehouse", "", "the hadoop catalog warehouse -dump reads and -apply writes")
	tableName := flag.String("table", "", "namespace.table for -dump")
	document := flag.String("document", "", "pipeline document whose first target -apply writes")
	inWarehouse := flag.String("in-warehouse", "", "warehouse holding the batch's input table")
	inTable := flag.String("in-table", "", "namespace.table of the batch of changes")
	batch := flag.Int64("batch", 0, "the batch number, used as the stream offset")
	flag.Parse()
	switch {
	case *dump:
		if err := dumpTable(*warehouse, *tableName); err != nil {
			fatal(err)
		}
		return
	case *apply:
		if err := applyBatch(*document, *inWarehouse, *inTable, *warehouse, *batch); err != nil {
			fatal(err)
		}
		return
	}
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
	if err := os.MkdirAll(s.Warehouse, 0o755); err != nil { // #nosec G301 -- developer tool: the warehouse directory named in its own spec file, read by the comparison afterwards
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
		p, e1 := strconv.ParseInt(strings.TrimSpace(ps[0]), 10, 32)
		sc, e2 := strconv.ParseInt(strings.TrimSpace(ps[1]), 10, 32)
		if e1 != nil || e2 != nil {
			break
		}
		dt, err := iceberg.DecimalTypeOf(int(p), int(sc))
		if err != nil {
			return kind{}, err
		}
		return kind{dt, &arrow.Decimal128Type{Precision: int32(p), Scale: int32(sc)}}, nil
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
		n, err := integer32(cell)
		bb.Append(n)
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

// integer32 parses a cell bound for an int column; a value outside int32 is
// an error, not a wrapped number.
func integer32(cell any) (int32, error) {
	n, err := strconv.ParseInt(fmt.Sprint(cell), 10, 32)
	if err != nil {
		return 0, err
	}
	return int32(n), nil
}

// openCatalog opens a hadoop catalog over a directory.
func openCatalog(ctx context.Context, warehouse string) (icecatalog.Catalog, error) {
	if warehouse == "" {
		return nil, fmt.Errorf("-warehouse is required")
	}
	cats := sources.Catalogs{"c": {Kind: "hadoop", Warehouse: warehouse, Access: "readwrite"}}
	cat, _, err := cats.OpenForWrite(ctx, "c")
	return cat, err
}

// dumpTable prints a table in the spec's encoding. Deletes are applied by the
// scan, so a table a merge left with equality deletes reads as its current rows.
func dumpTable(warehouse, name string) error {
	ctx := context.Background()
	cat, err := openCatalog(ctx, warehouse)
	if err != nil {
		return err
	}
	tbl, err := cat.LoadTable(ctx, icetable.Identifier(strings.Split(name, ".")))
	if err != nil {
		return fmt.Errorf("loading %s: %w", name, err)
	}
	f, err := sources.ScanTable(ctx, tbl, iceberg.AlwaysTrue{})
	if err != nil {
		return err
	}
	cols := make([]column, len(f.Fields))
	for i, fl := range f.Fields {
		t, err := typeName(fl)
		if err != nil {
			return err
		}
		cols[i] = column{Name: fl.Name, Type: t}
	}
	rows := make([][]any, 0, f.NumRows())
	for r := 0; r < f.NumRows(); r++ {
		row := make([]any, len(f.Fields))
		for i, v := range f.Row(r) {
			row[i] = cell(v)
		}
		rows = append(rows, row)
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]any{"columns": cols, "rows": rows})
}

func typeName(fl frame.Field) (string, error) {
	switch fl.Kind {
	case frame.KindInt:
		return "bigint", nil
	case frame.KindFloat:
		return "double", nil
	case frame.KindString:
		return "string", nil
	case frame.KindBool:
		return "boolean", nil
	case frame.KindDate:
		return "date", nil
	case frame.KindTimestamp:
		return "timestamp", nil
	case frame.KindDecimal:
		return fmt.Sprintf("decimal(%d,%d)", fl.Precision(), fl.Scale()), nil
	}
	return "", fmt.Errorf("column %s: %s cannot be dumped", fl.Name, fl.Kind)
}

func cell(v frame.Value) any {
	if v.Null {
		return nil
	}
	switch v.Kind {
	case frame.KindInt:
		return v.I
	case frame.KindFloat:
		return v.F
	case frame.KindString:
		return v.S
	case frame.KindBool:
		return v.B
	case frame.KindDate:
		return v.T.UTC().Format("2006-01-02")
	case frame.KindTimestamp:
		return v.T.UTC().Format("2006-01-02T15:04:05.999999Z")
	case frame.KindDecimal:
		return v.String()
	}
	return nil
}

// seqOffset is the stream position of a batch: its number. The sink wants an
// offset it can write beside the rows; a driver of this name is registered so
// the offset can be read back from the table.
type seqOffset int64

func (seqOffset) Driver() string                  { return "diff" }
func (p seqOffset) Payload() string               { return strconv.FormatInt(int64(p), 10) }
func (p seqOffset) Compare(o cdc.Offset) int      { return int(p - o.(seqOffset)) }
func (p seqOffset) Covers(o cdc.Offset) bool      { return p >= o.(seqOffset) }
func (p seqOffset) Merge(o cdc.Offset) cdc.Offset { return max(p, o.(seqOffset)) }

type seqDriver struct{}

func (seqDriver) Name() string { return "diff" }
func (seqDriver) ParseOffset(s string) (cdc.Offset, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	return seqOffset(n), err
}
func (seqDriver) Open(cdc.Config) (cdc.Connector, error) {
	return nil, fmt.Errorf("difflake applies batches; it does not read a source")
}

func init() { cdc.Register(seqDriver{}) }

// applyBatch merges one batch of changes into the document's first target.
func applyBatch(document, inWarehouse, inTable, warehouse string, batch int64) error {
	ctx := context.Background()
	raw, err := os.ReadFile(document) // #nosec G304 -- developer tool: the pipeline document named in its own spec file; only read
	if err != nil {
		return err
	}
	// Only the target is read: the document as a whole is a cdc load over a
	// batch source, which the contract's cross-checks would refuse to load.
	var doc struct {
		Pipeline struct {
			Blocks  []struct{ Name string } `json:"blocks"`
			Targets []contract.Target       `json:"targets"`
		} `json:"pipeline"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("%s: %w", document, err)
	}
	if len(doc.Pipeline.Targets) == 0 {
		return fmt.Errorf("%s has no target", document)
	}
	target := doc.Pipeline.Targets[0]
	in, err := openCatalog(ctx, inWarehouse)
	if err != nil {
		return err
	}
	itbl, err := in.LoadTable(ctx, icetable.Identifier(strings.Split(inTable, ".")))
	if err != nil {
		return fmt.Errorf("loading %s: %w", inTable, err)
	}
	changes, err := sources.ScanTable(ctx, itbl, iceberg.AlwaysTrue{})
	if err != nil {
		return err
	}
	out, err := openCatalog(ctx, warehouse)
	if err != nil {
		return err
	}
	sink, err := targets.OpenCDCSink(ctx, out, target, doc.Pipeline.Blocks[0].Name, changes.Fields)
	if err != nil {
		return err
	}
	res, err := sink.Apply(ctx, changes, false, seqOffset(batch))
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(res)
}
