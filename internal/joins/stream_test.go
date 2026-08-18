package joins

import (
	"errors"
	"testing"

	"github.com/xogtatech/etl-engine-go/internal/frame"
)

// The claim the seam rests on: streaming the probe side changes where the rows
// are, and nothing else. Row order is compared, not just the multiset, because
// a batch size is an implementation detail of the source — two runs of one
// pipeline must not produce different files because a database returned rows in
// a different number of round trips.
func TestStreamingJoinMatchesTheResidentJoin(t *testing.T) {
	l, r := bigSides(60_000)

	for _, typ := range []Type{Inner, Left, Semi, Anti} {
		resident := runWith(t, l, r, typ, 1)

		for _, batch := range []int{1, 7, 1000, 1 << 20} {
			got, err := frame.Collect(ExecuteStream(frame.Batches(l, batch), r, Spec{
				Type:      typ,
				LeftKeys:  []string{"key"},
				RightKeys: []string{"key"},
			}))
			if err != nil {
				t.Fatalf("%s in %d-row batches: %v", typ, batch, err)
			}
			if got == nil {
				t.Fatalf("%s in %d-row batches produced no batches at all", typ, batch)
			}
			sameFrame(t, got, resident, string(typ))
		}
	}
}

// A composite key takes the rendered path, and the keying is chosen once from
// the first batch, so it has to be the right choice for all of them.
func TestStreamingJoinOnACompositeKeyMatchesTheResidentJoin(t *testing.T) {
	l, r := compositeSides(20_000)
	spec := Spec{
		Type:      Inner,
		LeftKeys:  []string{"region", "key"},
		RightKeys: []string{"region", "key"},
		Workers:   1,
	}
	resident, err := Execute(l, r, spec)
	if err != nil {
		t.Fatal(err)
	}
	got, err := frame.Collect(ExecuteStream(frame.Batches(l, 512), r, spec))
	if err != nil {
		t.Fatal(err)
	}
	sameFrame(t, got, resident.Frame, "composite streamed")
}

// A join that owes rows nothing has matched yet cannot answer a batch at a
// time, and has to say so rather than quietly dropping them.
func TestStreamingRefusesTheTypesItCannotAnswer(t *testing.T) {
	l, r := bigSides(1_000)

	for _, typ := range []Type{Full, Right} {
		if CanStream(typ) {
			t.Errorf("%s reports that it can stream", typ)
		}
		var got error
		for _, err := range ExecuteStream(frame.Of(l), r, Spec{
			Type: typ, LeftKeys: []string{"key"}, RightKeys: []string{"key"},
		}) {
			if err != nil {
				got = err
			}
		}
		if got == nil {
			t.Errorf("%s streamed without complaint", typ)
		}
	}
}

// An error part-way through the probe side is the normal failure — the tenth
// batch is where a connection drops — so it has to reach the consumer instead
// of ending the stream as though it were done.
func TestAnErrorPartWayThroughTheProbeSideSurfaces(t *testing.T) {
	l, r := bigSides(1_000)
	boom := errors.New("the source gave up")

	failing := func(yield func(*frame.Frame, error) bool) {
		n := 0
		for batch, err := range frame.Batches(l, 100) {
			if n == 3 {
				yield(nil, boom)
				return
			}
			if !yield(batch, err) {
				return
			}
			n++
		}
	}

	var got error
	var batches int
	for _, err := range ExecuteStream(failing, r, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"},
	}) {
		if err != nil {
			got = err
			break
		}
		batches++
	}
	if !errors.Is(got, boom) {
		t.Fatalf("the stream ended with %v, want the source's error", got)
	}
	if batches != 3 {
		t.Fatalf("saw %d batches before the error, want 3", batches)
	}
}

// An empty probe side is a real case — a filtered block that matched nothing —
// and must not be a crash or a phantom row.
func TestAnEmptyProbeSideYieldsNothing(t *testing.T) {
	_, r := bigSides(1_000)
	empty := func(yield func(*frame.Frame, error) bool) {}

	n, err := frame.Rows(ExecuteStream(empty, r, Spec{
		Type: Inner, LeftKeys: []string{"key"}, RightKeys: []string{"key"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("an empty probe side produced %d rows", n)
	}
}
