package frame

import (
	"unsafe"
)

// Ownership of frames and column storage.
//
// # The rule
//
// A frame is built by one owner and then handed on. Once it has been handed
// on it is frozen: nobody, neither the stage that built it nor any stage that
// receives it, changes its rows, its columns or its schema again, and no
// buffer it refers to is ever recycled. A stage that wants something
// different builds a new frame, and the views below make that cheap.
//
// "Handed on" is any of: yielded from a stream, sent on a channel, returned
// from a node, kept by a stage that retains rows (a join's build side, the
// aggregate recorder, a window buffer, a dead letter, a quality sample, a
// target's open row group), or wrapped by another frame (View, Slice, Clone,
// NewFromColumns, Gather of text). Before that the builder owns it outright
// and may append; after it, the frame is read-only for everyone.
//
// The rule is the only one that is safe, because storage is shared by design
// and nothing counts who shares it:
//
//   - View, Slice, Clone and the projection stage (renames and drops) alias a
//     column's slices rather than copying them; NewFromColumns shares the
//     Column objects themselves.
//   - Gather and a filter copy the 8-byte cells, but a text cell is a string
//     header, and the strings of a reader's batch point into that batch's
//     one text buffer (sources/pqstrings.go). Anything that keeps a text
//     cell (a group key, a min or max, a collected list, a window or join
//     build side) keeps that whole buffer reachable.
//   - A list, struct or map Value is a view of its column and row.
//   - The Iceberg writer hands a batch's fixed-width and contiguous text
//     storage to Arrow without a copy (targets/wrap.go).
//   - The window plan cache is keyed by frame identity (window/plan.go).
//
// So a batch's buffers are dead when nothing references them, and the garbage
// collector is the only thing that decides that. A reader must not return a
// batch's []int64, []string, text buffer or bitmap to a pool after emitting
// the frame, however finished the consumer looks.
//
// What may be pooled is scratch that never becomes part of a frame: a
// decoder's level and value buffers, a selection's masks, an aggregate
// morsel's hashes and permutation. Each such pool hands a buffer back only
// when its last reader is done, and in an ownership-check build (below) a
// released buffer is poisoned instead of pooled, so a reader that outlived
// its release reads garbage and the tests that cover it fail.
//
// CollectOwned is the one place a consumer lets go of a batch early, and it
// lets go of its own references only (see collect); it never changes the
// frames it received.
//
// # Checking it
//
// Built with -tags artio_ownercheck, the engine enforces the rule:
//
//   - Freeze, called where a frame is handed on (a node's batches and frames,
//     dead letters, a target's input), marks the frame and its columns frozen
//     and records a fingerprint of everything they hold. An append to a
//     frozen frame or column panics at the append.
//   - VerifyFrozen re-fingerprints every frozen frame still alive and reports
//     each one whose contents changed after it was handed on, which catches
//     writes that do not go through an append (a slice written in place, a
//     schema reassigned, a column swapped or let go). runner.Run calls it
//     at the end of every run and panics on a violation.
//   - The scratch pools poison what they are given back (ReleaseScratch)
//     and do not reuse it.
//
// Without the tag all of this compiles away: OwnerCheck is a false constant,
// and Freeze and the guards on the append paths are dead code.
//
//	go test -tags artio_ownercheck ./...

// OwnerCheck reports whether this binary was built with -tags artio_ownercheck.
const OwnerCheck = ownerCheck

// Freeze marks f as handed on and returns it. In an ownership-check build an
// append to f or to any of its columns panics from now on, and VerifyFrozen
// reports a change to anything f holds; otherwise it does nothing.
func Freeze(f *Frame) *Frame {
	if !ownerCheck || f == nil || f.frozen.Swap(true) {
		return f
	}
	for _, c := range f.cols {
		if c != nil {
			c.freeze()
		}
	}
	registerFrozen(f)
	return f
}

func (c *Column) freeze() {
	if c.frozen.Swap(true) {
		return
	}
	if c.child != nil {
		c.child.freeze()
	}
	for _, ch := range c.children {
		ch.freeze()
	}
}

// VerifyFrozen reports every frame frozen by Freeze, and still alive, whose
// contents have changed since. It is nil in a build without the check.
func VerifyFrozen() error { return verifyFrozen() }

const frozenAppend = "frame: OWNERSHIP_VIOLATION: append to a column that was already handed on " +
	"(frozen by frame.Freeze); build a new frame instead (see internal/frame/ownership.go)"

// mutating guards every append to a column.
func (c *Column) mutating() {
	if ownerCheck && c.frozen.Load() {
		panic(frozenAppend)
	}
}

// mutating guards every append to a frame, including one with no columns.
func (f *Frame) mutating() {
	if ownerCheck && f.frozen.Load() {
		panic(frozenAppend)
	}
}

// scratchCell is what a pool may hold and poison: plain values, no pointers.
type scratchCell interface {
	~int8 | ~uint8 | ~int16 | ~uint16 | ~int32 | ~uint32 | ~int64 | ~uint64 | ~int | ~uint | ~float64
}

// ReleaseScratch is called by a pool as a buffer is given back. It reports
// whether the pool may keep the buffer for reuse. In an ownership-check build
// it overwrites the buffer with 0xA5 bytes and answers false, so a reader that
// still holds the buffer reads values no computation produces instead of the
// next user's, and the pool allocates afresh.
func ReleaseScratch[T scratchCell](b []T) bool {
	if !ownerCheck {
		return true
	}
	if len(b) > 0 {
		var zero T
		bytes := unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(b))), len(b)*int(unsafe.Sizeof(zero)))
		for i := range bytes {
			bytes[i] = 0xA5
		}
	}
	return false
}

// ReleaseScratchBools is ReleaseScratch for a mask of booleans, poisoned to
// all true: a released selection then keeps every row.
func ReleaseScratchBools(b []bool) bool {
	if !ownerCheck {
		return true
	}
	for i := range b {
		b[i] = true
	}
	return false
}

// ReleaseScratchRefs is ReleaseScratch for a buffer of references (byte
// slices, strings), which it clears rather than fill with bytes a collector
// would read as pointers.
func ReleaseScratchRefs[T any](b []T) bool {
	if !ownerCheck {
		return true
	}
	clear(b)
	return false
}
