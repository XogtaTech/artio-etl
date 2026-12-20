package maintain

import (
	"context"
	"errors"
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/targets"
)

// randomScript is a source's history as the sink sees it: per batch, at most
// one final operation per key, an insert only for a key that does not exist and
// an update or delete only for one that does.
func randomScript(seed int64, batches, keys int) [][]chg {
	rng := rand.New(rand.NewSource(seed))
	exists := map[int64]bool{}
	var out [][]chg
	for b := 0; b < batches; b++ {
		var cs []chg
		used := map[int64]bool{}
		for n := 1 + rng.Intn(6); n > 0; n-- {
			k := int64(1 + rng.Intn(keys))
			if used[k] {
				continue
			}
			used[k] = true
			switch {
			case !exists[k]:
				cs = append(cs, chg{k, fmt.Sprintf("n%d-%d", k, b), int64(b), "I"})
				exists[k] = true
			case rng.Intn(4) == 0:
				cs = append(cs, chg{k, "", 0, "D"})
				exists[k] = false
			default:
				cs = append(cs, chg{k, fmt.Sprintf("n%d-%d", k, b), int64(b), "U"})
			}
		}
		out = append(out, cs)
	}
	return out
}

// The stream commits batches while a second process compacts the same table in
// a loop. Whatever interleaving happens, the compacted table must hold exactly
// what an untouched twin fed the same batches holds: no delete lost, no row
// resurrected, no batch dropped.
func TestCompactionRacingTheSinkLosesNothing(t *testing.T) {
	for _, name := range []string{"historized", "replace"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cat := newCatalog(t)
			mk := func(table, strategy string) *targets.CDCSink {
				if name == "historized" {
					return open(t, cat, histTarget(table, strategy))
				}
				return open(t, cat, replaceTarget(table, strategy))
			}
			raced := mk("c.raced", "merge-on-read")
			twin := mk("c.twin", "merge-on-read")
			cow := mk("c.cow", "copy-on-write")

			// The race is forced, not left to timing: until a conflict has been
			// caught, the compactor is held between its read and its commit until
			// the sink has committed another batch, so its first attempt looks at
			// a table that moved after the snapshot it read.
			var caught atomic.Int64
			stop := make(chan struct{})
			beforeCommit = func(readID int64) {
				if caught.Load() > 0 {
					return
				}
				// Hold until the sink has committed a delete the rewrite did not
				// read, which is exactly what its validation must catch.
				for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
					select {
					case <-stop:
						return
					default:
					}
					tbl, err := cat.LoadTable(ctx, ident("c.raced"))
					if err != nil || tbl.CurrentSnapshot() == nil || tbl.CurrentSnapshot().SnapshotID == readID {
						continue
					}
					fs, err := tbl.FS(ctx)
					if err != nil {
						return
					}
					rs := tbl.SnapshotByID(readID)
					if rs == nil {
						return
					}
					was, err1 := loadLive(ctx, fs, rs)
					now, err2 := loadLive(ctx, fs, tbl.CurrentSnapshot())
					if err1 != nil || err2 != nil {
						return
					}
					for p := range now.Deletes {
						if _, ok := was.Deletes[p]; !ok {
							return
						}
					}
				}
			}
			TestingDisableValidation = os.Getenv("ARTIO_MAINTAIN_BREAK_VALIDATION") != ""
			t.Cleanup(func() { beforeCommit = nil; TestingDisableValidation = false })

			var wg sync.WaitGroup
			var cycles, conflicts, rewritten, gaveUp int
			var cerr error
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					rep, err := Compact(ctx, cat, ident("c.raced"), Options{MaxAttempts: 4})
					if err != nil && !errors.Is(err, ErrTooManyConflicts) {
						cerr = err
						return
					}
					time.Sleep(2 * time.Millisecond)
					cycles++
					conflicts += rep.Conflicts
					caught.Add(int64(rep.Conflicts))
					if err != nil {
						gaveUp++
					} else if !rep.Nothing {
						rewritten++
					}
				}
			}()
			sc := randomScript(7, 60, 25)
			for i, b := range sc {
				if len(b) == 0 {
					continue
				}
				time.Sleep(15 * time.Millisecond) // batches arrive spaced, as a stream's do
				apply(t, raced, int64(i+1), i+1, b...)
				apply(t, twin, int64(i+1), i+1, b...)
				apply(t, cow, int64(i+1), i+1, b...)
			}
			close(stop)
			wg.Wait()
			if cerr != nil {
				t.Fatalf("compaction failed: %v", cerr)
			}
			t.Logf("%d compaction cycles: %d rewrote, %d gave up after repeated conflicts, %d conflicts caught in all", cycles, rewritten, gaveUp, conflicts)
			if rewritten == 0 || conflicts == 0 {
				t.Fatalf("the race was not exercised: %d rewrites, %d conflicts", rewritten, conflicts)
			}
			if d := diffRows(rows(t, cat, "c.twin"), rows(t, cat, "c.raced")); d != "" {
				t.Fatalf("the table compacted under the stream differs from the untouched twin:\n%s", d)
			}
			if d := diffRows(rows(t, cat, "c.cow"), rows(t, cat, "c.raced")); d != "" {
				t.Fatalf("differs from copy-on-write:\n%s", d)
			}
			o1, _, _ := raced.Offset()
			if o1 == nil || o1.Compare(tpos(int64(len(sc)))) > 0 {
				t.Fatalf("offset = %v", o1)
			}
		})
	}
}
