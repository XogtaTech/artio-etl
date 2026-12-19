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
// Errors never carry a value: a driver's text can quote a rejected row, so
// only codes and names the document already holds are reported.
package deliver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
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
	// Status is committed once the destination holds the rows, aborted when
	// it was left as it was, dry-run when nothing was opened.
	Status string `json:"status"`
	// TransactionalID is a kafka delivery's producer transactional id.
	TransactionalID string `json:"transactionalId,omitempty"`
}

// Run identifies the run a delivery belongs to.
type Run struct {
	Pipeline string
	RunID    string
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
	commit(ctx context.Context) error
	// abort leaves the destination as it was and releases everything.
	abort(ctx context.Context)
	// close releases what commit did not.
	close()
	bytes() int64
}

// abortTimeout bounds an abort: a destination that has stopped answering
// does not hold the run's exit, and what it was staging is never visible.
const abortTimeout = 30 * time.Second

// Staged is one delivery between its opening and its commit or abort.
type Staged struct {
	res   Delivered
	sink  sink
	state string // "", written, committed, aborted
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
		s.sink, err = openDatabase(ctx, conn, d)
	case contract.DeliverFile:
		s.sink, err = openFile(ctx, conn, d, run)
	case contract.DeliverKafka:
		var k *kafkaSink
		k, err = openKafka(ctx, conn, d, run)
		if err == nil {
			s.sink = k
			s.res.TransactionalID = k.txnID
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
	return nil
}

// Commit makes the staged rows visible under the destination's final name.
func (s *Staged) Commit(ctx context.Context) error {
	if s.state != "written" {
		return s.tag(failed("INTERNAL: commit of a delivery that was not written"))
	}
	if err := s.sink.commit(ctx); err != nil {
		s.sink.abort(context.WithoutCancel(ctx))
		s.state = "aborted"
		s.res.Status = StatusAborted
		return s.tag(err)
	}
	s.sink.close()
	s.state = "committed"
	s.res.Status = StatusCommitted
	return nil
}

// Abort leaves the destination as it was. It is safe to call at any point,
// and more than once; after a commit it does nothing.
func (s *Staged) Abort() {
	if s == nil || s.state == "committed" || s.state == "aborted" {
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
