package sources

import (
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/artio-etl/internal/predicate"
)

// ---- row-group pruning ------------------------------------------------------

// pruner returns a test that is false only for a row group whose column
// statistics prove that no row satisfies the declared filters. Only integer
// columns are tested: their order is the engine's order and Parquet's, and
// their statistics carry no NaN, truncation or legacy sort-order ambiguity.
// Anything else, and any missing statistic, keeps the row group.
func (s *fastScan) pruner(fr *pqarrow.FileReader, cols fileColumns) func(*metadata.RowGroupMetaData) bool {
	if len(s.prune) == 0 {
		return nil
	}
	return func(rg *metadata.RowGroupMetaData) bool {
		for _, n := range s.prune {
			if !s.mayMatch(n, rg, cols) {
				return false
			}
		}
		return true
	}
}

type intStats struct {
	min, max int64
	nulls    int64
	rows     int64
	hasNulls bool
	valid    bool
}

func (s *fastScan) statsFor(column string, rg *metadata.RowGroupMetaData, cols fileColumns) intStats {
	id, ok := s.ids[strings.ToLower(column)]
	if !ok || !s.intIDs[id] {
		return intStats{}
	}
	idx, ok := cols.byID[id]
	if !ok {
		return intStats{}
	}
	cc, err := rg.ColumnChunk(idx)
	if err != nil {
		return intStats{}
	}
	st, err := cc.Statistics()
	if err != nil || st == nil {
		return intStats{}
	}
	out := intStats{rows: rg.NumRows()}
	if st.HasNullCount() {
		out.nulls, out.hasNulls = st.NullCount(), true
	}
	if !st.HasMinMax() {
		return out
	}
	switch t := st.(type) {
	case *metadata.Int64Statistics:
		out.min, out.max, out.valid = t.Min(), t.Max(), true
	case *metadata.Int32Statistics:
		out.min, out.max, out.valid = int64(t.Min()), int64(t.Max()), true
	}
	return out
}

func intLit(text string, k predicate.LitKind) (int64, bool) {
	if k != predicate.LitInt {
		return 0, false
	}
	var v int64
	if _, err := fmt.Sscanf(text, "%d", &v); err != nil {
		return 0, false
	}
	return v, true
}

// mayMatch is false only when the statistics rule the node out for every row.
func (s *fastScan) mayMatch(n predicate.FilterNode, rg *metadata.RowGroupMetaData, cols fileColumns) bool {
	switch t := n.(type) {
	case *predicate.AndNode:
		return s.mayMatch(t.Left, rg, cols) && s.mayMatch(t.Right, rg, cols)
	case *predicate.OrNode:
		return s.mayMatch(t.Left, rg, cols) || s.mayMatch(t.Right, rg, cols)
	case *predicate.NullNode:
		st := s.statsFor(t.Column, rg, cols)
		if !st.hasNulls {
			return true
		}
		if t.Negated {
			return st.nulls < st.rows
		}
		return st.nulls > 0
	case *predicate.CompareNode:
		st := s.statsFor(t.Column, rg, cols)
		lit, ok := intLit(t.Lit, t.LitKind)
		if !st.valid || !ok {
			return true
		}
		switch t.Op {
		case "=":
			return lit >= st.min && lit <= st.max
		case "!=", "<>":
			return !(st.min == st.max && st.min == lit && (!st.hasNulls || st.nulls == 0))
		case ">":
			return st.max > lit
		case ">=":
			return st.max >= lit
		case "<":
			return st.min < lit
		case "<=":
			return st.min <= lit
		}
		return true
	case *predicate.BetweenNode:
		st := s.statsFor(t.Column, rg, cols)
		lo, ok1 := intLit(t.Low, t.LowKind)
		hi, ok2 := intLit(t.High, t.HighKind)
		if !st.valid || !ok1 || !ok2 || t.Negated {
			return true
		}
		return st.max >= lo && st.min <= hi
	case *predicate.InNode:
		st := s.statsFor(t.Column, rg, cols)
		if !st.valid || t.Negated {
			return true
		}
		for i, v := range t.Values {
			lit, ok := intLit(v, t.Kinds[i])
			if !ok || (lit >= st.min && lit <= st.max) {
				return true
			}
		}
		return false
	}
	return true
}
