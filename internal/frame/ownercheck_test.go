//go:build artio_ownercheck

package frame

import (
	"strings"
	"testing"
)

// The ownership-check build's own tests: each kind of violation the check
// claims to catch is committed here on purpose, and must be caught.

func handedOnFrame(t *testing.T) *Frame {
	t.Helper()
	f := New([]Field{{Name: "i", Kind: KindInt}, {Name: "s", Kind: KindString}})
	for r := 0; r < 100; r++ {
		if err := f.Append([]Value{Int(int64(r)), Str("v")}); err != nil {
			t.Fatal(err)
		}
	}
	return Freeze(f)
}

func mustPanic(t *testing.T, what string, fn func()) {
	t.Helper()
	defer func() {
		r := recover()
		if r == nil {
			t.Fatalf("%s: no panic", what)
		}
		if !strings.Contains(r.(string), "OWNERSHIP_VIOLATION") {
			t.Fatalf("%s: panicked with %v", what, r)
		}
	}()
	fn()
}

func TestOwnerCheckRefusesAnAppendToAFrameHandedOn(t *testing.T) {
	f := handedOnFrame(t)
	mustPanic(t, "Frame.Append", func() { _ = f.Append([]Value{Int(1), Str("x")}) })
	mustPanic(t, "Column.Append", func() { f.Col(0).Append(Int(1)) })
	mustPanic(t, "AppendFrame", func() { f.AppendFrame(f) })
	// A column shared into another frame is the same column.
	g := NewFromColumns(f.Fields, []*Column{f.Col(0), f.Col(1)})
	mustPanic(t, "a shared column", func() { g.Col(1).Append(Str("x")) })
	// A view is a new column over clipped storage, and its owner may append.
	v := f.Clone(f.Fields)
	if err := v.Append([]Value{Int(1), Str("x")}); err != nil {
		t.Fatal(err)
	}
	if err := VerifyFrozen(); err != nil {
		t.Fatal(err)
	}
}

func TestOwnerCheckReportsAWriteThatIsNotAnAppend(t *testing.T) {
	for name, change := range map[string]func(f *Frame){
		"a cell written in place": func(f *Frame) { f.Col(0).Data().Fixed[7] = -1 },
		"a null set in place":     func(f *Frame) { f.Col(0).Data().Nulls[0] |= 1 },
		"a column let go":         func(f *Frame) { f.cols[1] = nil },
		"the schema renamed":      func(f *Frame) { f.Fields[0].Name = "j" },
	} {
		f := handedOnFrame(t)
		if f.Col(0).nulls == nil {
			f.Col(0).nulls = make([]uint64, 2)
		}
		if err := VerifyFrozen(); err != nil {
			t.Fatalf("%s: clean frame reported: %v", name, err)
		}
		change(f)
		err := VerifyFrozen()
		if err == nil || !strings.Contains(err.Error(), "OWNERSHIP_VIOLATION") {
			t.Fatalf("%s: not reported (%v)", name, err)
		}
		forgetFrozen()
	}
}

func TestReleaseScratchPoisonsAndRefusesReuse(t *testing.T) {
	ints := []int64{1, 2, 3}
	if ReleaseScratch(ints) {
		t.Fatal("a released buffer may not be pooled in an ownership-check build")
	}
	for _, v := range ints {
		if uint64(v) != 0xA5A5A5A5A5A5A5A5 {
			t.Fatalf("not poisoned: %x", v)
		}
	}
	live := []bool{false, false}
	if ReleaseScratchBools(live) || !live[0] || !live[1] {
		t.Fatal("bools not poisoned")
	}
	refs := []string{"a"}
	if ReleaseScratchRefs(refs) || refs[0] != "" {
		t.Fatal("refs not cleared")
	}
}
