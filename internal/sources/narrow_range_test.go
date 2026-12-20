package sources

import (
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// A file can declare decimal(10,2) and still store a value wider than an
// int64: the fast path took its low 64 bits. It now declines, so the
// general conversion reads the whole value.
func TestFixedDecimalDeclinesAValueWiderThanItsPrecision(t *testing.T) {
	dt := &arrow.Decimal128Type{Precision: 10, Scale: 2}
	b := array.NewDecimal128Builder(memory.NewGoAllocator(), dt)
	defer b.Release()
	b.Append(decimal128.New(0, 12345))
	b.Append(decimal128.New(1, 0)) // 2^64: past int64
	a := b.NewDecimal128Array()
	defer a.Release()
	dst := frame.NewColumnFor(frame.DecimalField("d", 10, 2), 2)
	if fixedDecimal(dst, a, frame.DecimalField("d", 10, 2)) {
		t.Fatal("fixedDecimal took a value past int64 by its low bits")
	}
	if dst.Len() != 0 {
		t.Fatalf("fixedDecimal wrote %d cells before declining", dst.Len())
	}

	ok := array.NewDecimal128Builder(memory.NewGoAllocator(), dt)
	defer ok.Release()
	ok.Append(decimal128.FromI64(-12345))
	ok.Append(decimal128.FromI64(math.MaxInt64))
	a2 := ok.NewDecimal128Array()
	defer a2.Release()
	dst2 := frame.NewColumnFor(frame.DecimalField("d", 10, 2), 2)
	if !fixedDecimal(dst2, a2, frame.DecimalField("d", 10, 2)) {
		t.Fatal("fixedDecimal declined values that fit an int64")
	}
}

// keepLocal's indices are int32: a batch past math.MaxInt32 rows is refused
// rather than wrapped.
func TestKeepLocalRefusesABatchPastInt32(t *testing.T) {
	s := &fastScan{keepRows: []int64{0, 5, math.MaxInt32 + 7}}
	if _, err := s.keepLocal(0, math.MaxInt32+10); err == nil {
		t.Fatal("keepLocal accepted a batch whose indices pass int32")
	}
	got, err := s.keepLocal(0, 10)
	if err != nil || len(got) != 2 || got[0] != 0 || got[1] != 5 {
		t.Fatalf("keepLocal(0, 10) = %v, %v; want [0 5]", got, err)
	}
}
