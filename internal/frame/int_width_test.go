package frame

import (
	"math"
	"strings"
	"testing"
)

// An entry position outside the cell answers nothing. A negative one used to
// read the previous cell's last entry, and one past 2^32 wrapped back inside.
func TestMapEntryOutsideTheCellIsEmpty(t *testing.T) {
	c := NewColumnFor(Field{Kind: KindMap, Elem: &Field{Kind: KindStruct, Child: []Field{
		{Name: "key", Kind: KindString},
		{Name: "value", Kind: KindInt},
	}}}, 2)
	c.AppendMap([]Value{Str("a"), Str("b")}, []Value{Int(1), Int(2)})
	c.AppendMap([]Value{Str("c")}, []Value{Int(3)})
	cell := c.At(1)
	if k := cell.MapKey(0); k.Null || k.S != "c" {
		t.Fatalf("MapKey(0) = %+v, want c", k)
	}
	for _, i := range []int{-1, 1, 1 << 32} {
		if k := cell.MapKey(i); !(k == Value{}) {
			t.Errorf("MapKey(%d) = %+v, want the empty value", i, k)
		}
		if v := cell.MapValue(i); !(v == Value{}) {
			t.Errorf("MapValue(%d) = %+v, want the empty value", i, v)
		}
	}
}

// A list or map column cannot index past MaxInt32 child elements; the offset
// is refused with the limit named rather than wrapped.
func TestListOffsetPastInt32IsRefused(t *testing.T) {
	if got := listOffset(math.MaxInt32); got != math.MaxInt32 {
		t.Fatalf("listOffset(MaxInt32) = %d", got)
	}
	defer func() {
		r := recover()
		if r == nil || !strings.Contains(r.(string), "int32 offsets") {
			t.Fatalf("listOffset(MaxInt32+1) recovered %v, want the int32-offset refusal", r)
		}
	}()
	_ = listOffset(math.MaxInt32 + 1)
}
