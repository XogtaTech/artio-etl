// Package deliver sends a block's rows to a destination outside the lake: a
// database table, a file on a local disk or an SFTP server, or a Kafka topic
// (contract 1.13, a target's `deliver`). It is the last step of a reverse
// pipeline, which reads protected lake data, reveals it under a vault grant
// and delivers clear values on-premises (ADR 0004 in artio-ingest).
//
// Every delivery is staged, then committed. Nothing is visible under the
// destination's final table, file name or topic until the run has written
// every target and passed every quality gate, and any failure before that,
// a vault refusing a reveal part-way through a stream included, removes what
// was staged:
//
//   - database: one transaction for the whole delivery, committed at the end
//     and rolled back on any error. A process that dies leaves an open
//     transaction the database rolls back.
//   - file: a sibling file named .<name>.artio-partial-<run id>, synced, then
//     renamed to the final name (create refuses an existing file). A failure
//     removes the partial; a process that dies can leave one, never a file
//     under the final name.
//   - kafka: one producer transaction under a transactional id stable per
//     pipeline and topic, committed at the end and aborted on failure. A
//     consumer reading with isolation.level=read_committed sees only
//     committed deliveries; a producer that died is fenced by the next run.
//
// A commit is a request to another system, and its answer can be lost: the
// destination may hold the rows although the run saw an error. Such a commit
// is never reported as aborted. Each delivery carries a delivery id
// (DeliveryID), and a sink reconciles a commit whose answer was lost against
// what its own staging left at the destination, where it can (reconcile): a
// file's staging name, which the commit's rename consumes. What it cannot
// settle is reported as commit_unknown (CodeCommitUnknown), which is never
// retried automatically. A database or kafka delivery is not reconciled:
// Artio creates no receipt or other object in the customer's system to make
// it possible (docs/adr/0004).
//
// Artio enforces rules within its own boundary and leaves upstream and
// downstream policy to the system's owner, making the choice visible rather
// than forbidden: a database's or kafka broker's transport is recorded, and
// warned about when the rows may be clear, not refused.
//
// Errors never carry a value: a driver's text can quote a rejected row, so
// only codes and names the document already holds are reported.
package deliver

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// The run failure codes a delivery ends with.
const (
	// CodeRefused: the delivery cannot be made as declared, and a retry will
	// meet the same answer: a column the table lacks, a value wider than its
	// fixed-width column, a file that already exists in create mode.
	CodeRefused = "DELIVERY_REFUSED"
	// CodeFailed: the destination could not be reached, or a write or commit
	// failed there. Nothing was left visible; a later run may succeed.
	CodeFailed = "DELIVERY_FAILED"
	// CodeCommitUnknown: the commit was sent and its answer was lost, and
	// the destination's own record could not settle whether it took effect.
	// The rows may be there. A retry could deliver them twice, so it is
	// never retryable: the delivery id says what to look for.
	CodeCommitUnknown = "DELIVERY_COMMIT_UNKNOWN"
)

// Error is a delivery that did not happen.
type Error struct {
	Code string
	// Target is the index of the target in the document.
	Target int
	msg    string
}

func (e *Error) Error() string { return e.Code + ": " + e.msg }

// Retryable reports whether a later run might succeed unchanged.
func (e *Error) Retryable() bool { return e.Code == CodeFailed }

func refused(format string, a ...any) error {
	return &Error{Code: CodeRefused, msg: fmt.Sprintf(format, a...)}
}

func failed(format string, a ...any) error {
	return &Error{Code: CodeFailed, msg: fmt.Sprintf(format, a...)}
}

// The states a delivery reports.
const (
	StatusStaged    = "staged"
	StatusCommitted = "committed"
	StatusAborted   = "aborted"
	StatusDryRun    = "dry-run"
	// StatusCommitUnknown: the commit was sent, its answer was lost, and
	// reconciling did not settle the outcome. The destination may hold the
	// rows.
	StatusCommitUnknown = "commit_unknown"
)

// Delivered is what one delivery target did, as the run result reports it.
type Delivered struct {
	// Target is the target's index in the document.
	Target      int    `json:"target"`
	Block       string `json:"block"`
	Connection  string `json:"connection"`
	Kind        string `json:"kind"`
	Destination string `json:"destination"`
	Format      string `json:"format,omitempty"`
	Mode        string `json:"mode,omitempty"`
	RowCount    int64  `json:"rowCount"`
	Bytes       int64  `json:"bytes,omitempty"`
	// SHA256 is a file delivery's checksum, hex, with Bytes its commit
	// record: a commit whose answer was lost is reconciled by it.
	SHA256 string `json:"sha256,omitempty"`
	// Status is committed once the destination holds the rows, aborted when
	// it was left as it was, commit_unknown when a commit's answer was lost
	// and could not be reconciled, dry-run when nothing was opened.
	Status string `json:"status"`
	// DeliveryID names this delivery in the run's evidence:
	// <pipeline>/<run id>/<target index>.
	DeliveryID string `json:"deliveryId,omitempty"`
	// Reconciled says the commit's answer was lost and Status was settled
	// from the destination's own record instead.
	Reconciled bool `json:"reconciled,omitempty"`
	// TransactionalID is a kafka delivery's producer transactional id.
	TransactionalID string `json:"transactionalId,omitempty"`
	// Transport is how a database or kafka delivery's rows travelled:
	// tls-verified, tls-unverified or plaintext, read from the
	// connection's own settings (and, for a postgres sslmode that
	// negotiates, from the connection made).
	Transport string `json:"transport,omitempty"`
	// TransportSetting is the setting Transport was read from, e.g.
	// "sslmode=verify-full" or "encrypt unset (the driver encrypts only the
	// login)".
	TransportSetting string `json:"transportSetting,omitempty"`
	// CarriesRevealed says the run reveals columns, so this delivery may
	// carry clear values.
	CarriesRevealed bool `json:"carriesRevealed,omitempty"`
}

// Run identifies the run a delivery belongs to.
type Run struct {
	Pipeline string
	RunID    string
	// Revealed says the run reveals a column, so its deliveries may carry
	// clear values. It is recorded, and warned about over plaintext; it
	// refuses nothing.
	Revealed bool
}

// warnOut is where a delivery's warnings are written.
var warnOut io.Writer = os.Stderr

// warnTransport warns that a run revealing columns delivers them over a
// transport that is not verified TLS. It refuses nothing: the destination's
// security is its owner's decision (ADR 0004), and the run's evidence
// records the transport and the setting it was read from.
func warnTransport(run Run, destination string, t sources.Transport) {
	if !run.Revealed || t.Mode == "" || t.Mode == sources.TransportVerified {
		return
	}
	fmt.Fprintf(warnOut, "artio-etl: warning: %s delivers revealed columns to %s over %s (%s); recorded as transport %q in the run's evidence\n",
		run.Pipeline, destination, t.Mode, t.Setting, t.Mode)
}

// DeliveryID is the id of one delivery target of a run:
// <pipeline>/<run id>/<target index>.
func DeliveryID(pipeline, runID string, target int) string {
	return pipeline + "/" + runID + "/" + strconv.Itoa(target)
}

// sink is one kind of destination.
type sink interface {
	// prepare checks the block's fields against the destination and starts
	// the staging (a transaction, a partial file). It is called once, before
	// the first row.
	prepare(ctx context.Context, fields []frame.Field) error
	write(ctx context.Context, f *frame.Frame) error
	// finish makes everything written durable in staging: the transaction
	// holds every row, the partial file is synced and closed, the producer
	// is flushed.
	finish(ctx context.Context) error
	// commit makes the delivery visible. An error wrapped by uncertain says
	// the request was sent and its answer lost: the destination may have
	// committed. Any other error means it did not.
	commit(ctx context.Context) error
	// reconcile settles a commit that returned an uncertain error from the
	// destination's own record. It answers outcomeUnknown when it cannot.
	reconcile(ctx context.Context) outcome
	// abort leaves the destination as it was and releases everything.
	abort(ctx context.Context)
	// close releases what commit did not.
	close()
	bytes() int64
}

// abortTimeout bounds an abort: a destination that has stopped answering
// does not hold the run's exit, and what it was staging is never visible.
const abortTimeout = 30 * time.Second

// reconcileTimeout bounds reconciling a commit whose answer was lost. A
// destination that cannot answer within it leaves the outcome unknown.
const reconcileTimeout = 60 * time.Second

// outcome is what reconciling a commit found.
type outcome int

const (
	outcomeUnknown outcome = iota
	outcomeCommitted
	outcomeNotCommitted
)

// uncertain wraps a commit error whose request reached, or may have
// reached, the destination: the commit may have taken effect.
type uncertain struct{ err error }

func (u *uncertain) Error() string { return u.err.Error() }
func (u *uncertain) Unwrap() error { return u.err }

func commitUncertain(err error) error { return &uncertain{err: err} }

// Staged is one delivery between its opening and its commit or abort.
type Staged struct {
	res  Delivered
	sink sink
	// "", written, committed, aborted, unknown
	state string
	// replaySafe: running the delivery again does not deliver its rows
	// twice (a file that replaces).
	replaySafe bool
}

// Plan records a delivery a dry run would make, without opening anything.
func Plan(index int, t contract.Target, rows int) Delivered {
	d := describe(index, t)
	d.RowCount = int64(rows)
	d.Status = StatusDryRun
	return d
}

func describe(index int, t contract.Target) Delivered {
	d := t.Deliver
	return Delivered{
		Target: index, Block: t.Block, Connection: d.Connection, Kind: d.Kind,
		Destination: d.Destination(), Format: d.Format, Mode: d.Mode, Status: StatusStaged,
	}
}

// Open connects to a delivery's destination and checks what can be checked
// before a row is read: the connection exists and is of the right kind, the
// destination is reachable, a database table exists and has every column of
// the block, a file to be created does not exist yet. fields is the block's
// schema as planned, or nil when the plan does not know it; the check is made
// again with the fields the block produces when the first rows arrive.
//
// Nothing is written: a database transaction, a partial file or a producer
// transaction starts when Write does.
func Open(ctx context.Context, conns *contract.Connections, index int, t contract.Target, fields []frame.Field, run Run) (*Staged, error) {
	if t.Deliver == nil {
		return nil, fmt.Errorf("INTERNAL: target %d is not a delivery", index)
	}
	d := t.Deliver
	s := &Staged{res: describe(index, t)}
	s.res.DeliveryID = DeliveryID(run.Pipeline, run.RunID, index)
	s.res.CarriesRevealed = run.Revealed
	var conn contract.Connection
	ok := false
	if conns != nil {
		conn, ok = conns.Connections[d.Connection]
	}
	if !ok {
		return nil, s.tag(refused("the connection %q is not in the connections file", d.Connection))
	}
	var err error
	switch d.Kind {
	case contract.DeliverDatabase:
		var db *dbSink
		db, err = openDatabase(ctx, conn, d, run)
		if err == nil {
			s.sink = db
			s.res.Transport = db.transport.Mode
			s.res.TransportSetting = db.transport.Setting
		}
	case contract.DeliverFile:
		s.sink, err = openFile(ctx, conn, d, run)
		s.replaySafe = d.Mode == "replace"
	case contract.DeliverKafka:
		var k *kafkaSink
		k, err = openKafka(ctx, conn, d, run)
		if err == nil {
			s.sink = k
			s.res.TransactionalID = k.txnID
			s.res.Transport = k.transport
			s.res.TransportSetting = k.transportSetting
		}
	default:
		err = refused("%q is not a delivery kind", d.Kind)
	}
	if err != nil {
		return nil, s.tag(err)
	}
	if fields != nil {
		if pc, ok := s.sink.(interface{ precheck([]frame.Field) error }); ok {
			if err := pc.precheck(fields); err != nil {
				s.sink.close()
				return nil, s.tag(err)
			}
		}
	}
	return s, nil
}

// tag names the delivery in an error and records the target index.
func (s *Staged) tag(err error) error {
	var de *Error
	if errors.As(err, &de) {
		if !strings.Contains(de.msg, "deliver:") {
			de.msg = fmt.Sprintf("deliver:%s/%s: %s", s.res.Connection, s.res.Destination, de.msg)
		}
		de.Target = s.res.Target
		return de
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return &Error{Code: CodeFailed, Target: s.res.Target,
			msg: fmt.Sprintf("deliver:%s/%s: cancelled", s.res.Connection, s.res.Destination)}
	}
	return &Error{Code: CodeFailed, Target: s.res.Target,
		msg: fmt.Sprintf("deliver:%s/%s: %v", s.res.Connection, s.res.Destination, err)}
}

// Write stages every row of the stream. It returns the stream's own error
// unchanged (a reveal the vault refused stays a reveal error); the caller
// then aborts. The rows are not visible at the destination until Commit.
func (s *Staged) Write(ctx context.Context, fields []frame.Field, rows frame.Stream) error {
	if s.state != "" {
		return s.tag(failed("INTERNAL: a delivery was written twice"))
	}
	s.state = "written"
	if err := s.sink.prepare(ctx, fields); err != nil {
		return s.tag(err)
	}
	for f, err := range rows {
		if err != nil {
			return err
		}
		if f == nil || f.NumRows() == 0 {
			continue
		}
		if err := s.sink.write(ctx, f); err != nil {
			return s.tag(err)
		}
		s.res.RowCount += int64(f.NumRows())
	}
	if err := ctx.Err(); err != nil {
		return s.tag(err)
	}
	if err := s.sink.finish(ctx); err != nil {
		return s.tag(err)
	}
	s.res.Bytes = s.sink.bytes()
	if c, ok := s.sink.(interface{ checksum() string }); ok {
		s.res.SHA256 = c.checksum()
	}
	return nil
}

// ReplaySafe reports whether running this delivery again would not deliver
// its rows a second time: a file that replaces. An append to a database or
// a topic would be made twice.
func (s *Staged) ReplaySafe() bool { return s != nil && s.replaySafe }

// Commit makes the staged rows visible under the destination's final name.
//
// A commit that fails before the destination could have taken it aborts the
// delivery (aborted). One whose answer was lost is reconciled against the
// destination's own record: committed, aborted, or, when that record cannot
// settle it, commit_unknown, which is left as it is (an abort could not
// undo a commit that happened) and is never retryable.
func (s *Staged) Commit(ctx context.Context) error {
	if s.state != "written" {
		return s.tag(failed("INTERNAL: commit of a delivery that was not written"))
	}
	err := s.sink.commit(ctx)
	if err == nil {
		s.sink.close()
		s.state = "committed"
		s.res.Status = StatusCommitted
		return nil
	}
	var u *uncertain
	if !errors.As(err, &u) {
		s.sink.abort(context.WithoutCancel(ctx))
		s.state = "aborted"
		s.res.Status = StatusAborted
		return s.tag(err)
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), reconcileTimeout)
	defer cancel()
	switch s.sink.reconcile(rctx) {
	case outcomeCommitted:
		s.sink.close()
		s.state = "committed"
		s.res.Status = StatusCommitted
		s.res.Reconciled = true
		return nil
	case outcomeNotCommitted:
		s.sink.abort(rctx)
		s.state = "aborted"
		s.res.Status = StatusAborted
		s.res.Reconciled = true
		return s.tag(u.err)
	}
	s.sink.close()
	s.state = "unknown"
	s.res.Status = StatusCommitUnknown
	return s.tag(&Error{Code: CodeCommitUnknown, msg: fmt.Sprintf(
		"the commit was sent and its answer lost (%s), and the destination could not confirm the outcome; "+
			"delivery %s may be there: check before running it again", errorText(u.err), s.res.DeliveryID)})
}

// errorText is a delivery error's message without its code.
func errorText(err error) string {
	var de *Error
	if errors.As(err, &de) {
		return de.msg
	}
	return err.Error()
}

// Abort leaves the destination as it was. It is safe to call at any point,
// and more than once; after a commit, or a commit whose outcome is unknown,
// it does nothing.
func (s *Staged) Abort() {
	if s == nil || s.state == "committed" || s.state == "aborted" || s.state == "unknown" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), abortTimeout)
	defer cancel()
	s.sink.abort(ctx)
	s.state = "aborted"
	s.res.Status = StatusAborted
}

// Result is what the delivery did, as the run result reports it.
func (s *Staged) Result() Delivered { return s.res }
