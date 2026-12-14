//go:build artio_ownercheck

package frame

import (
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"runtime"
	"strings"
	"sync"
	"unsafe"
	"weak"
)

const ownerCheck = true

// A frozen frame's record: the frame itself held weakly, so checking costs no
// memory the run would not otherwise hold, and the fingerprint of what it held
// when it was handed on.
type frozenFrame struct {
	f    weak.Pointer[Frame]
	sum  uint64
	rows int
	at   string
}

var (
	frozenMu   sync.Mutex
	frozenList []frozenFrame
	frozenSeed = maphash.MakeSeed()
)

func registerFrozen(f *Frame) {
	e := frozenFrame{f: weak.Make(f), sum: fingerprint(f), rows: f.NumRows(), at: callers()}
	frozenMu.Lock()
	frozenList = append(frozenList, e)
	if len(frozenList) >= 1<<14 && len(frozenList)&(len(frozenList)-1) == 0 {
		frozenList = liveFrozen(frozenList)
	}
	frozenMu.Unlock()
}

func liveFrozen(list []frozenFrame) []frozenFrame {
	out := list[:0]
	for _, e := range list {
		if e.f.Value() != nil {
			out = append(out, e)
		}
	}
	clear(list[len(out):])
	return out
}

func verifyFrozen() error {
	frozenMu.Lock()
	frozenList = liveFrozen(frozenList)
	list := append([]frozenFrame(nil), frozenList...)
	frozenMu.Unlock()
	var bad []string
	for _, e := range list {
		f := e.f.Value()
		if f == nil {
			continue
		}
		if fingerprint(f) != e.sum {
			bad = append(bad, fmt.Sprintf("a frame of %d rows (now %d) changed after it was handed on at\n%s",
				e.rows, f.NumRows(), e.at))
		}
	}
	if len(bad) == 0 {
		return nil
	}
	return fmt.Errorf("OWNERSHIP_VIOLATION: %d frozen frame(s) changed:\n%s", len(bad), strings.Join(bad, "\n"))
}

func callers() string {
	pc := make([]uintptr, 8)
	n := runtime.Callers(3, pc)
	frames := runtime.CallersFrames(pc[:n])
	var b strings.Builder
	for {
		fr, more := frames.Next()
		fmt.Fprintf(&b, "\t%s (%s:%d)\n", fr.Function, fr.File, fr.Line)
		if !more {
			break
		}
	}
	return b.String()
}

// fingerprint hashes everything a frame shows a reader: its schema, which
// Column objects it holds, and every cell of each, nulls masked to the
// column's length.
func fingerprint(f *Frame) uint64 {
	var h maphash.Hash
	h.SetSeed(frozenSeed)
	word := func(v uint64) {
		var b [8]byte
		binary.LittleEndian.PutUint64(b[:], v)
		h.Write(b[:])
	}
	word(uint64(len(f.Fields)))
	for _, fl := range f.Fields {
		h.WriteString(fl.Name)
		word(uint64(fl.Kind)<<32 | uint64(uint32(fl.scale)))
		word(uint64(fl.precision))
	}
	word(uint64(f.n))
	word(uint64(len(f.cols)))
	for _, c := range f.cols {
		word(uint64(uintptr(unsafe.Pointer(c))))
		if c != nil {
			hashColumn(&h, word, c)
		}
	}
	return h.Sum64()
}

func hashColumn(h *maphash.Hash, word func(uint64), c *Column) {
	n := c.n
	word(uint64(c.kind)<<32 | uint64(uint32(c.scale)))
	word(uint64(n))
	words := func(s []int64) {
		if len(s) > 0 {
			h.Write(unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(s))), len(s)*8))
		}
	}
	words(c.fixed[:min(n, len(c.fixed))])
	words(c.hi[:min(n, len(c.hi))])
	for _, s := range c.text[:min(n, len(c.text))] {
		word(uint64(len(s)))
		h.WriteString(s)
	}
	h.Write(c.kinds[:min(n, len(c.kinds))])
	// The bitmap as the column's n bits: a missing word reads as no nulls, as
	// IsNull reads it, and bits past n are not the column's.
	for i := 0; i < (n+63)/64; i++ {
		var w uint64
		if i < len(c.nulls) {
			w = c.nulls[i]
		}
		if rem := n - i*64; rem < 64 {
			w &= 1<<uint(rem) - 1
		}
		word(w)
	}
	for _, o := range c.offsets[:min(n+1, len(c.offsets))] {
		word(uint64(uint32(o)))
	}
	if c.child != nil {
		hashColumn(h, word, c.child)
	}
	for _, ch := range c.children {
		hashColumn(h, word, ch)
	}
}

// forgetFrozen drops every record, for the check's own tests.
func forgetFrozen() {
	frozenMu.Lock()
	frozenList = nil
	frozenMu.Unlock()
}
