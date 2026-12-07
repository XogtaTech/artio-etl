package maintain

import (
	"errors"
	"fmt"
	"sort"
	"testing"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
)

func data(path string, size int64, seq int64, part map[int]any) *fileRef {
	return &fileRef{Path: path, Size: size, Seq: seq, Partition: part, Content: iceberg.EntryContentData}
}

func eq(path string, seq int64, part map[int]any) *fileRef {
	return &fileRef{Path: path, Seq: seq, Partition: part, Content: iceberg.EntryContentEqDeletes}
}

func pos(path string, seq int64, ref string, part map[int]any) *fileRef {
	return &fileRef{Path: path, Seq: seq, Partition: part, Content: iceberg.EntryContentPosDeletes, Referenced: ref}
}

func cand(r *fileRef, deletes int) candidate { return candidate{ref: r, deletes: deletes} }

func paths(g group) []string {
	var out []string
	for _, c := range g.Files {
		out = append(out, c.ref.Path)
	}
	sort.Strings(out)
	return out
}

const mb = 1 << 20

func TestSelectionTakesSmallFilesAndFilesWithDeletes(t *testing.T) {
	p := Policy{Target: 100 * mb}
	cands := []candidate{
		cand(data("small1", 5*mb, 1, nil), 0),
		cand(data("small2", 6*mb, 2, nil), 0),
		cand(data("big-clean", 90*mb, 3, nil), 0),   // at least 75% of target, no deletes: left alone
		cand(data("big-deleted", 99*mb, 4, nil), 2), // big but a delete applies: taken
	}
	got := selectGroups(cands, p)
	var all []string
	for _, g := range got {
		all = append(all, paths(g)...)
	}
	sort.Strings(all)
	want := []string{"big-deleted", "small1", "small2"}
	if fmt.Sprint(all) != fmt.Sprint(want) {
		t.Fatalf("selected %v, want %v", all, want)
	}
}

func TestSelectionTurnsTheDeleteTriggerOff(t *testing.T) {
	cands := []candidate{cand(data("a", 90*mb, 1, nil), 9), cand(data("b", 5*mb, 1, nil), 0), cand(data("c", 5*mb, 1, nil), 0)}
	got := selectGroups(cands, Policy{Target: 100 * mb, MinDeleteFiles: -1})
	if len(got) != 1 || fmt.Sprint(paths(got[0])) != "[b c]" {
		t.Fatalf("groups = %+v", got)
	}
	got = selectGroups(cands, Policy{Target: 100 * mb, MinDeleteFiles: 10})
	if len(got) != 1 {
		t.Fatalf("a threshold of 10 must not take a file with 9: %+v", got)
	}
}

func TestSelectionNeverRewritesALoneCleanFile(t *testing.T) {
	// One small file with nothing applying to it would be rewritten to itself.
	if got := selectGroups([]candidate{cand(data("only", mb, 1, nil), 0)}, Policy{Target: 100 * mb}); len(got) != 0 {
		t.Fatalf("groups = %+v", got)
	}
	// With a delete applying it is worth rewriting even alone.
	if got := selectGroups([]candidate{cand(data("only", mb, 1, nil), 1)}, Policy{Target: 100 * mb}); len(got) != 1 {
		t.Fatalf("groups = %+v", got)
	}
}

func TestBinPackingFillsToTheTargetPerPartition(t *testing.T) {
	var cands []candidate
	// Ten 30 MB files in partition 1 pack three to a 100 MB bin: 3+3+3+1.
	for i := 0; i < 10; i++ {
		cands = append(cands, cand(data(fmt.Sprintf("p1-%d", i), 30*mb, int64(i), map[int]any{1000: int32(1)}), 0))
	}
	// Two files in partition 2 are never mixed with partition 1's.
	cands = append(cands, cand(data("p2-a", 10*mb, 1, map[int]any{1000: int32(2)}), 0), cand(data("p2-b", 10*mb, 1, map[int]any{1000: int32(2)}), 0))
	got := selectGroups(cands, Policy{Target: 100 * mb, Min: 40 * mb})
	var sizes []int
	byPart := map[string]int{}
	for _, g := range got {
		sizes = append(sizes, len(g.Files))
		byPart[g.Key]++
		if g.Size > 100*mb && len(g.Files) > 1 {
			t.Errorf("bin of %d bytes exceeds the target", g.Size)
		}
	}
	sort.Ints(sizes)
	// 3,3,3 from partition 1 (the lone leftover 30 MB file is dropped: nothing to merge it with), 2 from partition 2.
	if fmt.Sprint(sizes) != "[2 3 3 3]" {
		t.Fatalf("group sizes = %v", sizes)
	}
	if len(byPart) != 2 {
		t.Fatalf("partitions = %v", byPart)
	}
}

func TestDifferentSpecsAreNeverPacked(t *testing.T) {
	a := data("a", mb, 1, map[int]any{1000: int32(1)})
	b := data("b", mb, 1, map[int]any{1000: int32(1)})
	b.SpecID = 1
	if got := selectGroups([]candidate{cand(a, 0), cand(b, 0)}, Policy{Target: 100 * mb}); len(got) != 0 {
		t.Fatalf("one file per spec has nothing to merge with: %+v", got)
	}
}

func TestADeleteFileIsDeadOnlyWhenEveryFileItAppliesToIsRewritten(t *testing.T) {
	l := &live{Data: map[string]*fileRef{}, Deletes: map[string]*fileRef{}}
	for _, d := range []*fileRef{data("d1", 1, 1, nil), data("d2", 1, 2, nil), data("d3", 1, 5, nil)} {
		l.Data[d.Path] = d
	}
	e3 := eq("e3", 3, nil) // applies to files with seq < 3: d1, d2
	l.Deletes[e3.Path] = e3

	dead := func(rewritten ...string) []string {
		rw := map[string]bool{}
		for _, p := range rewritten {
			rw[p] = true
		}
		var out []string
		for _, d := range deadDeletes(l, rw) {
			out = append(out, d.Path)
		}
		return out
	}
	if got := dead(); len(got) != 0 {
		t.Fatalf("nothing rewritten: %v", got)
	}
	if got := dead("d1"); len(got) != 0 {
		t.Fatalf("d2 is still under it: %v", got)
	}
	if got := dead("d1", "d2"); fmt.Sprint(got) != "[e3]" {
		t.Fatalf("both older files rewritten: %v", got)
	}
	// d3 has seq 5, above the delete's 3: it is never affected, whether rewritten or not.
	if got := dead("d1", "d2", "d3"); fmt.Sprint(got) != "[e3]" {
		t.Fatalf("all rewritten: %v", got)
	}
}

func TestDeadDeletesKeepsPositionDeletesThatNameLiveFiles(t *testing.T) {
	l := &live{Data: map[string]*fileRef{}, Deletes: map[string]*fileRef{}}
	l.Data["a"] = data("a", 1, 1, nil)
	l.Data["b"] = data("b", 1, 1, nil)
	p := pos("p", 2, "a", nil)
	dangling := pos("gone", 2, "nowhere", nil)
	unnamed := pos("u", 2, "", nil)
	for _, d := range []*fileRef{p, dangling, unnamed} {
		l.Deletes[d.Path] = d
	}
	var got []string
	for _, d := range deadDeletes(l, map[string]bool{"a": true}) {
		got = append(got, d.Path)
	}
	// p names a, which is rewritten: dead. gone names a file that is not in the
	// table: dangling, dead. u names none and applies to b (seq 1 <= 2): alive.
	if fmt.Sprint(got) != "[gone p]" {
		t.Fatalf("dead = %v", got)
	}
}

func TestPartitionsDecideWhichDeletesApply(t *testing.T) {
	p1, p2 := map[int]any{1000: "x"}, map[int]any{1000: "y"}
	l := &live{Data: map[string]*fileRef{
		"in-x": data("in-x", 1, 1, p1), "in-y": data("in-y", 1, 1, p2),
	}, Deletes: map[string]*fileRef{}}
	ex := eq("ex", 5, p1)
	l.Deletes[ex.Path] = ex
	// Rewriting the file in x kills the delete scoped to x even though y's file stays.
	if d := deadDeletes(l, map[string]bool{"in-x": true}); len(d) != 1 {
		t.Fatalf("dead = %v", d)
	}
	// An unpartitioned delete applies everywhere: y's file keeps it alive.
	g := eq("global", 5, nil)
	l.Deletes = map[string]*fileRef{g.Path: g}
	if d := deadDeletes(l, map[string]bool{"in-x": true}); len(d) != 0 {
		t.Fatalf("a global delete died while y's file survives: %v", d)
	}
}

// --- validation -------------------------------------------------------------

func liveOf(data []*fileRef, deletes []*fileRef) *live {
	l := &live{Data: map[string]*fileRef{}, Deletes: map[string]*fileRef{}}
	for _, d := range data {
		l.Data[d.Path] = d
	}
	for _, d := range deletes {
		l.Deletes[d.Path] = d
	}
	return l
}

func conflict(err error) bool {
	var ce *ConflictError
	return errors.As(err, &ce)
}

func TestValidationAcceptsAnUnchangedTableAndConcurrentAppends(t *testing.T) {
	a, b := data("a", 1, 1, nil), data("b", 1, 2, nil)
	e := eq("e", 3, nil)
	read := liveOf([]*fileRef{a, b}, []*fileRef{e})
	// Another writer appended a file and nothing else.
	cur := liveOf([]*fileRef{a, b, data("new", 1, 4, nil)}, []*fileRef{e})
	if err := validate(read, cur, []*fileRef{a, b}, []*fileRef{e}); err != nil {
		t.Fatal(err)
	}
}

func TestValidationRejectsADeleteFileThatArrivedAfterTheRead(t *testing.T) {
	a := data("a", 1, 1, nil)
	read := liveOf([]*fileRef{a}, nil)
	cases := map[string]*fileRef{
		"equality delete, unpartitioned":  eq("e", 9, nil),
		"position delete naming the file": pos("p", 9, "a", nil),
		"position delete naming nothing":  pos("p", 9, "", nil),
	}
	for name, d := range cases {
		cur := liveOf([]*fileRef{a}, []*fileRef{d})
		if err := validate(read, cur, []*fileRef{a}, nil); !conflict(err) {
			t.Errorf("%s: err = %v, want a conflict", name, err)
		}
	}
}

func TestValidationLetsADeleteInAnotherPartitionThrough(t *testing.T) {
	a := data("a", 1, 1, map[int]any{1000: "x"})
	read := liveOf([]*fileRef{a}, nil)
	elsewhere := eq("e", 9, map[int]any{1000: "y"})
	if err := validate(read, liveOf([]*fileRef{a}, []*fileRef{elsewhere}), []*fileRef{a}, nil); err != nil {
		t.Fatalf("a delete scoped to another partition cannot reach the rewritten file: %v", err)
	}
	here := eq("e2", 9, map[int]any{1000: "x"})
	if err := validate(read, liveOf([]*fileRef{a}, []*fileRef{here}), []*fileRef{a}, nil); !conflict(err) {
		t.Fatalf("a delete scoped to this partition must conflict: %v", err)
	}
	// A position delete naming a file elsewhere does not matter.
	other := pos("p", 9, "somewhere-else", nil)
	if err := validate(read, liveOf([]*fileRef{a, data("somewhere-else", 1, 1, nil)}, []*fileRef{other}), []*fileRef{a}, nil); err != nil {
		t.Fatalf("a position delete naming another file: %v", err)
	}
}

func TestValidationRejectsFilesThatAnotherCommitRemoved(t *testing.T) {
	a, b := data("a", 1, 1, nil), data("b", 1, 1, nil)
	e := eq("e", 3, nil)
	read := liveOf([]*fileRef{a, b}, []*fileRef{e})
	// Another compaction replaced b.
	cur := liveOf([]*fileRef{a, data("b2", 1, 4, nil)}, []*fileRef{e})
	if err := validate(read, cur, []*fileRef{a, b}, nil); !conflict(err) {
		t.Fatalf("err = %v", err)
	}
	// Another compaction removed the delete file this one meant to remove.
	cur = liveOf([]*fileRef{a, b}, nil)
	if err := validate(read, cur, []*fileRef{a, b}, []*fileRef{e}); !conflict(err) {
		t.Fatalf("err = %v", err)
	}
}

func TestValidationCanBeDisabledOnlyThroughTheTestingSwitch(t *testing.T) {
	a := data("a", 1, 1, nil)
	read := liveOf([]*fileRef{a}, nil)
	cur := liveOf([]*fileRef{a}, []*fileRef{eq("e", 9, nil)})
	TestingDisableValidation = true
	defer func() { TestingDisableValidation = false }()
	if err := validate(read, cur, []*fileRef{a}, nil); err != nil {
		t.Fatal("the switch did not switch")
	}
}
