package runner

import (
	"context"
	"fmt"
	"strings"

	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/quality"
	"github.com/xogtatech/artio-etl/internal/targets"
)

// deadLetterWriter turns a quality gate's dead-letter declaration into a
// writer: files under the warehouse for csv, jsonl and parquet, or an
// append into a real Iceberg table in the named catalog for `iceberg`. The
// materialised gate and the streaming gate both go through it, so what a
// dead letter is does not depend on which of them ran.
type deadLetterWriter struct {
	spec quality.DeadLetter
	opt  targets.Options // file formats: warehouse and the format the dead letter lands in
	ro   Options         // iceberg: the catalogs, the context, the budget and writer counts
}

func newDeadLetterWriter(spec quality.DeadLetter, opt targets.Options, ro Options) deadLetterWriter {
	switch {
	case spec.Format != "":
		opt.Format = spec.Format
	case opt.Format == "iceberg":
		// The run's format names where the target lands, which needs a
		// catalog; a dead letter that names none cannot follow it there.
		opt.Format = "parquet"
	}
	if ro.Ctx == nil {
		ro.Ctx = context.Background()
	}
	return deadLetterWriter{spec: spec, opt: opt, ro: ro}
}

func (w deadLetterWriter) iceberg() bool { return w.spec.Format == "iceberg" }

func (w deadLetterWriter) target() contract.Target {
	return contract.Target{
		Format: "iceberg", Catalog: w.spec.Catalog, Table: w.spec.Table,
		Load: contract.Load{Mode: "append"},
	}
}

// writeFrame lands the rejected rows of a materialised gate.
func (w deadLetterWriter) writeFrame(f *frame.Frame) (*targets.Written, error) {
	if !w.iceberg() {
		if err := targets.CheckFormat(w.opt.Format); err != nil {
			return nil, err
		}
		return targets.Write(f, w.spec.Table, "append", w.opt)
	}
	cat, _, err := w.ro.Catalogs.OpenForWrite(w.ro.Ctx, w.spec.Catalog)
	if err != nil {
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: dead letter catalog %q: %v", w.spec.Catalog, err)
	}
	iw, err := targets.WriteIceberg(w.ro.Ctx, cat, w.target(), f, nil)
	if err != nil {
		return nil, err
	}
	return w.settled(iw, cat), nil
}

// writeStream lands the rejected batches of a streaming gate, a batch at a
// time on the caller's goroutine.
func (w deadLetterWriter) writeStream(batches frame.Stream, fields []frame.Field) (*targets.Written, error) {
	if !w.iceberg() {
		if err := targets.CheckFormat(w.opt.Format); err != nil {
			return nil, err
		}
		return targets.WriteStreamParallel(batches, fields, w.spec.Table, "append", w.opt, w.ro.TargetWriters)
	}
	cat, _, err := w.ro.Catalogs.OpenForWrite(w.ro.Ctx, w.spec.Catalog)
	if err != nil {
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: dead letter catalog %q: %v", w.spec.Catalog, err)
	}
	iw, err := targets.WriteIcebergStream(w.ro.Ctx, cat, w.target(), batches, fields, nil,
		w.ro.Budget, w.ro.MergeWorkers, w.ro.TargetWriters)
	if err != nil {
		return nil, err
	}
	return w.settled(iw, cat), nil
}

// settled records the snapshot the append committed, so the manifest says
// which version of the table holds this run's rejected rows.
func (w deadLetterWriter) settled(iw *targets.IcebergWrite, cat interface {
	LoadTable(context.Context, icetable.Identifier) (*icetable.Table, error)
},
) *targets.Written {
	out := iw.Written
	out.Table = w.spec.Table
	if tbl, err := cat.LoadTable(w.ro.Ctx, icetable.Identifier(strings.Split(strings.TrimSpace(w.spec.Table), "."))); err == nil {
		if s := tbl.CurrentSnapshot(); s != nil {
			out.Snapshot = s.SnapshotID
		}
	}
	return &out
}
