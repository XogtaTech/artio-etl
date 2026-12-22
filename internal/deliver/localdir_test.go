package deliver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/localfs"
)

// The pentest of 2026-12-21 (B-01, E-7): a local-directory delivery was a
// string check on the base and a lexical check on the path. A directory
// under the base that is a symlink, or a base on a network or FUSE mount,
// received revealed values with no egress "permitted"; and reconciling a lost
// commit answer trusted names rather than content.

// fakeFS makes fsOf answer as a network filesystem from the n-th call on (0:
// every call), restoring it when the test ends.
func fakeFS(t *testing.T, from int) *int {
	t.Helper()
	calls := 0
	real := fsOf
	fsOf = func(f *os.File) (localfs.FS, error) {
		calls++
		if calls >= from {
			return localfs.FS{Name: "nfs", Network: true}, nil
		}
		return real(f)
	}
	t.Cleanup(func() { fsOf = real })
	return &calls
}

func revealingConns(base, egress string) *contract.Connections {
	return &contract.Connections{Connections: map[string]contract.Connection{
		"files": {Driver: "file", BasePath: base, Egress: egress},
	}}
}

func deliverAll(ctx context.Context, conns *contract.Connections, target contract.Target, run Run) (*Staged, error) {
	f := testFrame(row(1, "4111", nil), row(2, "4222", nil))
	st, err := Open(ctx, conns, 0, target, f.Fields, run)
	if err != nil {
		return nil, err
	}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		st.Abort()
		return st, err
	}
	if err := st.Commit(ctx); err != nil {
		return st, err
	}
	return st, nil
}

// E-7: a directory under the base that is a symlink, to outside the base or
// not, is never written through: nothing reaches its target.
func TestASymlinkedDirectoryUnderTheBaseIsNotWrittenThrough(t *testing.T) {
	for _, mode := range []string{"replace", "create"} {
		t.Run(mode, func(t *testing.T) {
			base, outside := t.TempDir(), t.TempDir()
			if err := os.Symlink(outside, filepath.Join(base, "sub")); err != nil {
				t.Fatal(err)
			}
			_, err := deliverAll(context.Background(), fileConns(base), fileTarget("sub/x.csv", "csv", mode), Run{Pipeline: "p", RunID: "r1"})
			if err == nil || deliveryError(t, err).Code != CodeRefused || !strings.Contains(err.Error(), "symbolic link") {
				t.Fatalf("delivered through a symlink: %v", err)
			}
			if got := listDir(t, outside); len(got) != 0 {
				t.Fatalf("written outside the base: %v", got)
			}
			// Deeper too, and a link that stays beneath the base.
			if err := os.MkdirAll(filepath.Join(base, "real", "deep"), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(base, "real"), filepath.Join(base, "inside")); err != nil {
				t.Fatal(err)
			}
			_, err = deliverAll(context.Background(), fileConns(base), fileTarget("inside/deep/x.csv", "csv", mode), Run{Pipeline: "p", RunID: "r2"})
			if err == nil || deliveryError(t, err).Code != CodeRefused {
				t.Fatalf("delivered through a symlink beneath the base: %v", err)
			}
		})
	}
}

// E-7, the race: a directory swapped for a symlink after the delivery was
// opened does not redirect the write; the file lands in the directory that
// was opened, never at the link's target.
func TestADirectorySwappedForASymlinkMidRunDoesNotRedirectTheWrite(t *testing.T) {
	base, outside := t.TempDir(), t.TempDir()
	if err := os.Mkdir(filepath.Join(base, "sub"), 0o750); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	f := testFrame(row(1, "4111", nil))
	st, err := Open(ctx, fileConns(base), 0, fileTarget("sub/x.csv", "csv", "replace"), f.Fields, Run{Pipeline: "p", RunID: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(base, "sub"), filepath.Join(base, "moved")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(base, "sub")); err != nil {
		t.Fatal(err)
	}
	_ = st.Commit(ctx)
	if got := listDir(t, outside); len(got) != 0 {
		t.Fatalf("the swap redirected the write outside the base: %v", got)
	}
}

// B-01: a delivery that may carry revealed values on the local-directory
// default alone is refused when its directory is on a network or FUSE
// filesystem, before anything is written.
func TestARevealingDeliveryToANetworkFilesystemIsRefused(t *testing.T) {
	fakeFS(t, 0)
	base := t.TempDir()
	_, err := deliverAll(context.Background(), revealingConns(base, ""), fileTarget("out/x.csv", "csv", "replace"), Run{Pipeline: "p", RunID: "r1", Revealed: true})
	if err == nil || deliveryError(t, err).Code != CodeRefused || !strings.Contains(err.Error(), "nfs") ||
		!strings.Contains(err.Error(), "not a local disk") {
		t.Fatalf("delivered revealed values to a network filesystem: %v", err)
	}
	if got := listDir(t, base); len(got) != 0 {
		t.Fatalf("written: %v", got)
	}
	// The environment stating the destination is on premises is honoured,
	// and a run that reveals nothing is not held to it.
	if _, err := deliverAll(context.Background(), revealingConns(base, "permitted"), fileTarget("a.csv", "csv", "replace"), Run{Pipeline: "p", RunID: "r2", Revealed: true}); err != nil {
		t.Fatalf("egress permitted: %v", err)
	}
	if _, err := deliverAll(context.Background(), revealingConns(base, ""), fileTarget("b.csv", "csv", "replace"), Run{Pipeline: "p", RunID: "r3"}); err != nil {
		t.Fatalf("nothing revealed: %v", err)
	}
}

// B-01, the race: the directory is checked again immediately before the
// rename that makes the file visible. A directory that became a network
// filesystem between staging and commit is refused, and no file is visible
// under the final name.
func TestTheFilesystemIsCheckedAgainBeforeTheRename(t *testing.T) {
	for _, mode := range []string{"replace", "create"} {
		t.Run(mode, func(t *testing.T) {
			base := t.TempDir()
			ctx := context.Background()
			f := testFrame(row(1, "4111", nil))
			st, err := Open(ctx, revealingConns(base, ""), 0, fileTarget("out/x.csv", "csv", mode), f.Fields, Run{Pipeline: "p", RunID: "r1", Revealed: true})
			if err != nil {
				t.Fatal(err)
			}
			if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
				t.Fatal(err)
			}
			calls := fakeFS(t, 0)
			err = st.Commit(ctx)
			if err == nil || deliveryError(t, err).Code != CodeRefused || *calls == 0 {
				t.Fatalf("committed onto a network filesystem: %v (checks %d)", err, *calls)
			}
			if st.Result().Status != StatusAborted {
				t.Fatalf("%+v", st.Result())
			}
			if got := listDir(t, base); len(got) != 0 {
				t.Fatalf("left: %v", got)
			}
		})
	}
}

// halfLinkStore makes the final name (a link, as create does, or a copy)
// and loses the answer, leaving the staging name as well: the delivery is
// committed although the staging name is still there.
type halfLinkStore struct{ *localStore }

func (h halfLinkStore) renameNoClobber(from, to string) error {
	d, f, t, err := h.sameDir(from, to)
	if err != nil {
		return err
	}
	if err := d.Link(f, t); err != nil {
		return err
	}
	return io.ErrUnexpectedEOF
}

// E-7: reconciling a lost answer goes by content. The final name holding the
// run's bytes is committed, even with the staging name left beside it; a
// staging name alone does not make it "not committed" and so retryable,
// which would deliver it twice.
func TestALinkWhoseAnswerWasLostIsCommittedNotRetried(t *testing.T) {
	base := t.TempDir()
	ctx := context.Background()
	f := testFrame(row(1, "4111", nil), row(2, "4222", nil))
	st, err := Open(ctx, fileConns(base), 0, fileTarget("out/x.csv", "csv", "create"), f.Fields, Run{Pipeline: "p", RunID: "r9"})
	if err != nil {
		t.Fatal(err)
	}
	fs := st.sink.(*fileSink)
	fs.store = halfLinkStore{fs.store.(*localStore)}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	if err := st.Commit(ctx); err != nil {
		t.Fatalf("a delivered file was reported as not delivered: %v", err)
	}
	if r := st.Result(); r.Status != StatusCommitted || !r.Reconciled {
		t.Fatalf("%+v", r)
	}
	if got := listDir(t, base); len(got) != 1 || got[0] != "out/x.csv" {
		t.Fatalf("destination %v", got)
	}
}

// vanishingStore removes the staging file instead of renaming it and loses
// the answer: the staging name is gone, and the final name holds a file the
// run did not write.
type vanishingStore struct{ *localStore }

func (v vanishingStore) renameReplace(from, _ string) error {
	_ = v.remove(from)
	return io.ErrUnexpectedEOF
}

// E-7: a final name that holds someone else's file is not the run's commit.
func TestAFinalNameHoldingAnotherFileIsNotTakenForTheCommit(t *testing.T) {
	base := t.TempDir()
	if err := os.MkdirAll(filepath.Join(base, "out"), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "out", "x.csv"), []byte("yesterday\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	f := testFrame(row(1, "4111", nil))
	st, err := Open(ctx, fileConns(base), 0, fileTarget("out/x.csv", "csv", "replace"), f.Fields, Run{Pipeline: "p", RunID: "r9"})
	if err != nil {
		t.Fatal(err)
	}
	fs := st.sink.(*fileSink)
	fs.store = vanishingStore{fs.store.(*localStore)}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	err = st.Commit(ctx)
	if err == nil || deliveryError(t, err).Code != CodeCommitUnknown || st.Result().Status != StatusCommitUnknown {
		t.Fatalf("reconciled as %s: %v", st.Result().Status, err)
	}
}

// The commit record: a file delivery reports its size and SHA-256.
func TestAFileDeliveryRecordsItsChecksum(t *testing.T) {
	base := t.TempDir()
	st, err := deliverAll(context.Background(), fileConns(base), fileTarget("x.csv", "csv", "replace"), Run{Pipeline: "p", RunID: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(base, "x.csv"))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	if r := st.Result(); r.SHA256 != hex.EncodeToString(sum[:]) || r.Bytes != int64(len(raw)) {
		t.Fatalf("%+v, file %d bytes", r, len(raw))
	}
}
