package runner

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/sources"
)

// The function-heavy round's tables. bench.events keeps the first six columns
// of the earlier rounds value for value and adds the columns the function
// shapes need: a JSON string, an array<string>, more numerics and timestamps,
// a date string, a free-text note, a boolean, a numeric-looking code, and two
// constant string (sep) that stands in for the literal first argument of
// concat_ws, whose owning column is that argument.
//
// Every number that is summed is a multiple of 1/8, so a sum is exact in any
// order and the two engines cannot differ in the last bit by ordering alone.
// updated_at is distinct per row (the stride is coprime to the period), so no
// window ordering in these shapes has a tie for the two engines to break
// differently.

var fnRegions = []string{"US", "EU", "APAC", "LATAM", "MEA", "UK", "CA", "ANZ"}
var fnKinds = []string{"gold", "silver", "bronze"}
var fnCities = []string{"berlin", "Paris", "tokyo", "Lima", "cairo", "Oslo"}
var fnFirst = []string{"alice", "bob", "carol", "dave", "erin", "frank", "grace", "heidi"}
var fnLast = []string{"smith", "jones", "lee", "khan", "garcia", "muller", "rossi", "sato", "ng"}

func fnTagPool() []string {
	out := make([]string, 16)
	for i := range out {
		out[i] = "t" + strconv.Itoa(i)
	}
	return out
}

func writeFnTables(t *testing.T, cats sources.Catalogs, n int) {
	t.Helper()
	ctx := context.Background()
	cat, _, err := cats.OpenForWrite(ctx, "lake")
	if err != nil {
		t.Fatalf("open catalog: %v", err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"bench"}, nil); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	customers := max(n/20, 1)
	pf := iceberg.PrimitiveTypes
	eventsSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "event_id", Type: pf.Int64},
		iceberg.NestedField{ID: 2, Name: "cust_id", Type: pf.Int64},
		iceberg.NestedField{ID: 3, Name: "amount_cents", Type: pf.Int64},
		iceberg.NestedField{ID: 4, Name: "updated_at", Type: pf.TimestampTz},
		iceberg.NestedField{ID: 5, Name: "region", Type: pf.String},
		iceberg.NestedField{ID: 6, Name: "email", Type: pf.String},
		iceberg.NestedField{ID: 7, Name: "payload", Type: pf.String},
		iceberg.NestedField{ID: 8, Name: "tags", Type: &iceberg.ListType{ElementID: 20, Element: pf.String, ElementRequired: false}},
		iceberg.NestedField{ID: 9, Name: "qty", Type: pf.Int64},
		iceberg.NestedField{ID: 10, Name: "price", Type: pf.Float64},
		iceberg.NestedField{ID: 11, Name: "discount", Type: pf.Float64},
		iceberg.NestedField{ID: 12, Name: "created_at", Type: pf.TimestampTz},
		iceberg.NestedField{ID: 13, Name: "ship_date", Type: pf.String},
		iceberg.NestedField{ID: 14, Name: "note", Type: pf.String},
		iceberg.NestedField{ID: 15, Name: "flag", Type: pf.Bool},
		iceberg.NestedField{ID: 16, Name: "code", Type: pf.String},
		iceberg.NestedField{ID: 17, Name: "sep", Type: pf.String},
	)
	nf := func(name string, typ arrow.DataType) arrow.Field {
		return arrow.Field{Name: name, Type: typ, Nullable: true}
	}
	eventsArrow := arrow.NewSchema([]arrow.Field{
		nf("event_id", arrow.PrimitiveTypes.Int64), nf("cust_id", arrow.PrimitiveTypes.Int64),
		nf("amount_cents", arrow.PrimitiveTypes.Int64), nf("updated_at", arrow.FixedWidthTypes.Timestamp_us),
		nf("region", arrow.BinaryTypes.String), nf("email", arrow.BinaryTypes.String),
		nf("payload", arrow.BinaryTypes.String), nf("tags", arrow.ListOf(arrow.BinaryTypes.String)),
		nf("qty", arrow.PrimitiveTypes.Int64), nf("price", arrow.PrimitiveTypes.Float64),
		nf("discount", arrow.PrimitiveTypes.Float64), nf("created_at", arrow.FixedWidthTypes.Timestamp_us),
		nf("ship_date", arrow.BinaryTypes.String), nf("note", arrow.BinaryTypes.String),
		nf("flag", arrow.FixedWidthTypes.Boolean), nf("code", arrow.BinaryTypes.String),
		nf("sep", arrow.BinaryTypes.String),
	}, nil)
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	pool := fnTagPool()
	writeGapsTable(t, cat, "events", eventsSchema, eventsArrow, n, func(b *array.RecordBuilder, lo, hi int) {
		bi := func(k int) *array.Int64Builder { return b.Field(k).(*array.Int64Builder) }
		bs := func(k int) *array.StringBuilder { return b.Field(k).(*array.StringBuilder) }
		bf := func(k int) *array.Float64Builder { return b.Field(k).(*array.Float64Builder) }
		bt := func(k int) *array.TimestampBuilder { return b.Field(k).(*array.TimestampBuilder) }
		tags := b.Field(7).(*array.ListBuilder)
		tv := tags.ValueBuilder().(*array.StringBuilder)
		bflag := b.Field(14).(*array.BooleanBuilder)
		var buf []byte
		for i := lo; i < hi; i++ {
			bi(0).Append(int64(i))
			bi(1).Append(int64((i * 7919) % customers))
			if i%40 == 0 {
				bi(2).AppendNull()
			} else {
				bi(2).Append(int64(i%100000) - 50000)
			}
			// i*7919 mod a year of seconds repeats every 31,536,000 rows; the
			// microsecond of the lap keeps updated_at unique at any row count,
			// which the max_by/min_by and window shapes rely on (RIVALS.md).
			secs := base + int64((i*7919)%(365*86400))
			bt(3).Append(arrow.Timestamp(secs*1_000_000 + int64(i/(365*86400))))
			bs(4).Append(fnRegions[i%len(fnRegions)])
			if i%20 == 0 {
				bs(5).AppendNull()
			} else {
				bs(5).Append("User" + strconv.Itoa(i) + "@Example.COM")
			}
			if i%50 == 0 {
				bs(6).AppendNull()
			} else {
				buf = buf[:0]
				buf = append(buf, `{"id":`...)
				buf = strconv.AppendInt(buf, int64(i), 10)
				buf = append(buf, `,"k":"`...)
				buf = append(buf, fnKinds[i%3]...)
				buf = append(buf, `","v":`...)
				buf = strconv.AppendInt(buf, int64(i%1000), 10)
				buf = append(buf, '.')
				buf = append(buf, byte('0'+(i/7)%10), byte('0'+(i/3)%10))
				buf = append(buf, `,"n":{"d":`...)
				buf = strconv.AppendInt(buf, int64(i%7), 10)
				buf = append(buf, `}}`...)
				bs(6).Append(string(buf))
			}
			if i%53 == 0 {
				tags.AppendNull()
			} else {
				tags.Append(true)
				for j := 0; j < i%5; j++ {
					tv.Append(pool[(i*3+j*7)%16])
				}
			}
			bi(8).Append(int64(i%20 + 1))
			bf(9).Append(float64(i%9973) / 8)
			if i%7 == 0 {
				bf(10).AppendNull()
			} else {
				bf(10).Append(float64(i%25) / 100)
			}
			bt(11).Append(arrow.Timestamp((secs - int64(i%2592000)) * 1_000_000))
			if i%23 == 0 {
				bs(12).AppendNull()
			} else {
				bs(12).Append(time.Unix(secs+int64(i%10)*86400, 0).UTC().Format("2006-01-02"))
			}
			if i%17 == 0 {
				bs(13).AppendNull()
			} else {
				buf = buf[:0]
				buf = append(buf, "  order #"...)
				buf = strconv.AppendInt(buf, int64(i), 10)
				buf = append(buf, " SHIPPED to "...)
				buf = append(buf, fnCities[i%len(fnCities)]...)
				buf = append(buf, "; ref=AB-"...)
				buf = append(buf, byte('0'+(i/1000)%10), byte('0'+(i/100)%10), byte('0'+(i/10)%10), byte('0'+i%10))
				buf = append(buf, "  "...)
				bs(13).Append(string(buf))
			}
			bflag.Append(i%3 != 0)
			if i%11 == 0 {
				bs(15).Append("n/a")
			} else {
				bs(15).Append(strconv.Itoa(i % 1000))
			}
			bs(16).Append("|")
		}
	})

	custSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "cust_id", Type: pf.Int64},
		iceberg.NestedField{ID: 2, Name: "home_region", Type: pf.String},
		iceberg.NestedField{ID: 3, Name: "balance", Type: pf.Float64},
		iceberg.NestedField{ID: 4, Name: "segment", Type: pf.String},
		iceberg.NestedField{ID: 5, Name: "name", Type: pf.String},
	)
	custArrow := arrow.NewSchema([]arrow.Field{
		nf("cust_id", arrow.PrimitiveTypes.Int64), nf("home_region", arrow.BinaryTypes.String),
		nf("balance", arrow.PrimitiveTypes.Float64), nf("segment", arrow.BinaryTypes.String),
		nf("name", arrow.BinaryTypes.String),
	}, nil)
	segments := []string{"retail", "premier", "business", "private"}
	writeGapsTable(t, cat, "customers", custSchema, custArrow, customers, func(b *array.RecordBuilder, lo, hi int) {
		for i := lo; i < hi; i++ {
			b.Field(0).(*array.Int64Builder).Append(int64(i))
			b.Field(1).(*array.StringBuilder).Append(fnRegions[(i/3)%len(fnRegions)])
			b.Field(2).(*array.Float64Builder).Append(float64(i%1_000_000)/8 - 2500)
			b.Field(3).(*array.StringBuilder).Append(segments[i%len(segments)])
			b.Field(4).(*array.StringBuilder).Append(fnFirst[i%len(fnFirst)] + " " + fnLast[(i/8)%len(fnLast)])
		}
	})
	_ = memory.DefaultAllocator
}
