package deliver

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// fakeSink commits with a given error and reconciles to a given outcome.
type fakeSink struct {
	commitErr  error
	outcome    outcome
	reconciled bool
	aborted    bool
	closed     bool
}

func (f *fakeSink) prepare(context.Context, []frame.Field) error { return nil }
func (f *fakeSink) write(context.Context, *frame.Frame) error    { return nil }
func (f *fakeSink) finish(context.Context) error                 { return nil }
func (f *fakeSink) commit(context.Context) error                 { return f.commitErr }
func (f *fakeSink) reconcile(context.Context) outcome {
	f.reconciled = true
	return f.outcome
}
func (f *fakeSink) abort(context.Context) { f.aborted = true }
func (f *fakeSink) close()                { f.closed = true }
func (f *fakeSink) bytes() int64          { return 0 }

func stagedWith(sink sink) *Staged {
	return &Staged{
		res:   Delivered{Target: 2, Connection: "c", Destination: "d", Status: StatusStaged, DeliveryID: DeliveryID("p", "r1", 2)},
		sink:  sink,
		state: "written",
	}
}

func deliveryError(t *testing.T, err error) *Error {
	t.Helper()
	var de *Error
	if !errors.As(err, &de) {
		t.Fatalf("not a delivery error: %v", err)
	}
	return de
}

// A commit the destination answered with a refusal did not happen: aborted,
// retryable, nothing to reconcile.
func TestACommitRefusedByTheDestinationIsAborted(t *testing.T) {
	f := &fakeSink{commitErr: failed("committing: the database refused (SQLSTATE 40001)")}
	st := stagedWith(f)
	err := st.Commit(context.Background())
	if de := deliveryError(t, err); de.Code != CodeFailed || !de.Retryable() {
		t.Fatalf("%v", err)
	}
	if f.reconciled || !f.aborted || st.Result().Status != StatusAborted || st.Result().Reconciled {
		t.Fatalf("reconciled %v aborted %v result %+v", f.reconciled, f.aborted, st.Result())
	}
}

// A commit whose answer was lost, and which the destination cannot settle,
// is commit_unknown: never "aborted", never retryable, and not aborted
// afterwards (an abort cannot undo a commit that happened).
func TestACommitWhoseAnswerWasLostIsUnknownNotAborted(t *testing.T) {
	f := &fakeSink{commitErr: commitUncertain(failed("committing: the database could not be reached")), outcome: outcomeUnknown}
	st := stagedWith(f)
	err := st.Commit(context.Background())
	de := deliveryError(t, err)
	if de.Code != CodeCommitUnknown || de.Retryable() || de.Target != 2 {
		t.Fatalf("%v (target %d)", err, de.Target)
	}
	if !strings.Contains(err.Error(), "p/r1/2") {
		t.Fatalf("the error does not name the delivery id: %v", err)
	}
	if !f.reconciled || f.aborted || !f.closed {
		t.Fatalf("reconciled %v aborted %v closed %v", f.reconciled, f.aborted, f.closed)
	}
	st.Abort()
	if f.aborted || st.Result().Status != StatusCommitUnknown {
		t.Fatalf("Abort after an unknown commit: aborted %v status %s", f.aborted, st.Result().Status)
	}
}

func TestALostCommitAnswerReconciledAsCommittedIsCommitted(t *testing.T) {
	f := &fakeSink{commitErr: commitUncertain(failed("lost")), outcome: outcomeCommitted}
	st := stagedWith(f)
	if err := st.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if r := st.Result(); r.Status != StatusCommitted || !r.Reconciled || f.aborted {
		t.Fatalf("%+v aborted %v", r, f.aborted)
	}
}

func TestALostCommitAnswerReconciledAsNotCommittedIsAbortedAndRetryable(t *testing.T) {
	f := &fakeSink{commitErr: commitUncertain(failed("lost")), outcome: outcomeNotCommitted}
	st := stagedWith(f)
	err := st.Commit(context.Background())
	if de := deliveryError(t, err); de.Code != CodeFailed || !de.Retryable() {
		t.Fatalf("%v", err)
	}
	if r := st.Result(); r.Status != StatusAborted || !r.Reconciled || !f.aborted {
		t.Fatalf("%+v aborted %v", r, f.aborted)
	}
}

// lossyStore renames as asked and then answers with an error, as an SFTP
// server whose answer was lost with its connection would; or, with
// noRename, fails without renaming.
type lossyStore struct {
	*localStore
	noRename bool
}

func (l lossyStore) renameReplace(from, to string) error {
	if !l.noRename {
		if err := l.localStore.renameReplace(from, to); err != nil {
			return err
		}
	}
	return io.ErrUnexpectedEOF
}

func (l lossyStore) renameNoClobber(from, to string) error {
	if !l.noRename {
		if err := l.localStore.renameNoClobber(from, to); err != nil {
			return err
		}
	}
	return io.ErrUnexpectedEOF
}

func stagedFile(t *testing.T, base, mode string, noRename bool) *Staged {
	t.Helper()
	ctx := context.Background()
	f := testFrame(row(1, "4111", nil), row(2, "4222", nil))
	st, err := Open(ctx, fileConns(base), 0, fileTarget("out/x.csv", "csv", mode), f.Fields, Run{Pipeline: "p", RunID: "r9"})
	if err != nil {
		t.Fatal(err)
	}
	fs := st.sink.(*fileSink)
	fs.store = lossyStore{localStore: fs.store.(*localStore), noRename: noRename}
	if err := st.Write(ctx, f.Fields, stream(f)); err != nil {
		t.Fatal(err)
	}
	return st
}

// The rename happened and its answer was lost: the staging name is gone and
// the final name is there, so the delivery is committed, not aborted.
func TestAFileRenameWhoseAnswerWasLostIsReconciledAsCommitted(t *testing.T) {
	for _, mode := range []string{"replace", "create"} {
		t.Run(mode, func(t *testing.T) {
			base := t.TempDir()
			st := stagedFile(t, base, mode, false)
			if err := st.Commit(context.Background()); err != nil {
				t.Fatal(err)
			}
			if r := st.Result(); r.Status != StatusCommitted || !r.Reconciled || r.DeliveryID != "p/r9/0" {
				t.Fatalf("%+v", r)
			}
			if got := listDir(t, base); len(got) != 1 || got[0] != "out/x.csv" {
				t.Fatalf("destination %v", got)
			}
		})
	}
}

// The rename did not happen: reconciling removes the staging name, which
// also stops a late rename, and the delivery is aborted and retryable.
func TestAFileRenameThatDidNotHappenIsReconciledAsAborted(t *testing.T) {
	base := t.TempDir()
	st := stagedFile(t, base, "replace", true)
	err := st.Commit(context.Background())
	if de := deliveryError(t, err); de.Code != CodeFailed || !de.Retryable() {
		t.Fatalf("%v", err)
	}
	if r := st.Result(); r.Status != StatusAborted || !r.Reconciled {
		t.Fatalf("%+v", r)
	}
	if got := listDir(t, base); len(got) != 0 {
		t.Fatalf("left behind: %v", got)
	}
}

// A store that cannot be asked again leaves the outcome unknown.
func TestAFileRenameThatCannotBeReconciledIsUnknown(t *testing.T) {
	base := t.TempDir()
	st := stagedFile(t, base, "replace", false)
	st.sink.(*fileSink).reopen = func(context.Context) (fileStore, error) { return nil, io.ErrClosedPipe }
	err := st.Commit(context.Background())
	if de := deliveryError(t, err); de.Code != CodeCommitUnknown || de.Retryable() {
		t.Fatalf("%v", err)
	}
	if st.Result().Status != StatusCommitUnknown {
		t.Fatalf("%+v", st.Result())
	}
	// Left as it is: the delivered file is not removed.
	if _, err := os.Stat(filepath.Join(base, "out", "x.csv")); err != nil {
		t.Fatal(err)
	}
}

// tls is a strict boolean: a value that is not one is refused, never read as
// false.
func TestKafkaTLSIsAStrictBoolean(t *testing.T) {
	conn := func(props map[string]string) contract.Connection {
		p := map[string]string{"brokers": "h:9093"}
		for k, v := range props {
			p[k] = v
		}
		return contract.Connection{Driver: "kafka", Properties: p}
	}
	for _, v := range []string{"true", "TRUE", "True", "1", "false", "False", "0"} {
		if _, err := kafkaOptions(conn(map[string]string{"tls": v})); err != nil {
			t.Errorf("tls %q: %v", v, err)
		}
	}
	for _, v := range []string{"", "yes", "on", "ture", " true", "2", "enabled"} {
		_, err := kafkaOptions(conn(map[string]string{"tls": v}))
		if err == nil || deliveryError(t, err).Code != CodeRefused {
			t.Errorf("tls %q was accepted: %v", v, err)
		}
	}
	if _, err := kafkaOptions(conn(nil)); err != nil {
		t.Errorf("absent tls: %v", err)
	}
	if _, err := kafkaOptions(conn(map[string]string{"tls_ca": "-----BEGIN CERTIFICATE-----"})); err == nil ||
		!strings.Contains(err.Error(), "tls_ca") {
		t.Errorf("a tls_ca without tls: %v", err)
	}
	if _, err := kafkaOptions(conn(map[string]string{"tls": "false", "tls_ca": "x"})); err == nil {
		t.Error("a tls_ca with tls false was accepted")
	}
}
