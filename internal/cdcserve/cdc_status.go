package cdcserve

import (
	"context"

	"github.com/xogtatech/artio-etl/internal/runner"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/targets"
)

// --- status -----------------------------------------------------------------

// BlockStatus is what a target table says about its stream.
type BlockStatus struct {
	Block  string `json:"block"`
	Driver string `json:"driver"`
	Table  string `json:"table"`
	// Offset is the committed offset, "<driver>:<position>".
	Offset string `json:"offset,omitempty"`
	// LagUnit is what a distance between two such offsets counts (see
	// BlockReport.Lag); `cdc status` reads only the table, so it names the
	// unit and leaves the lag to /metrics.
	LagUnit  string `json:"lagUnit,omitempty"`
	Snapshot string `json:"snapshot,omitempty"`
	// LastCommit is when the table last committed anything.
	LastCommit string `json:"lastCommit,omitempty"`
	Rows       string `json:"rows,omitempty"`
	Note       string `json:"note,omitempty"`
}

// CDCStatus reads each cdc block's committed offset from its target table.
func CDCStatus(ctx context.Context, doc *contract.Document, o runner.Options) ([]BlockStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var out []BlockStatus
	for _, b := range doc.Pipeline.Blocks {
		if !b.IsCDC() {
			continue
		}
		for _, t := range doc.Pipeline.Targets {
			if t.Block != b.Name {
				continue
			}
			cat, _, err := o.Catalogs.OpenForWrite(ctx, t.Catalog)
			if err != nil {
				return nil, err
			}
			st, err := targets.ReadCDCStatus(ctx, cat, t, b.Name)
			if err != nil {
				return nil, err
			}
			bs := BlockStatus{Block: b.Name, Driver: b.Source.Driver, Table: t.Table, Offset: st.Offset, Snapshot: st.Snapshot,
				LastCommit: st.LastCommit, Rows: st.Rows, Note: st.Note}
			if o, perr := cdc.ParseOffset(st.Offset); perr == nil {
				bs.LagUnit = cdc.UnitOf(o)
			}
			out = append(out, bs)
		}
	}
	return out, nil
}
