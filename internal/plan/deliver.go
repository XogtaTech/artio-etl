package plan

import (
	"fmt"
	"sort"
	"strings"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// CheckDelivery answers what a delivery target asks of its block's schema,
// before anything is read: a fixed-width file declares a width for every
// column and none for a column the block does not have, and a kafka key
// names a column of the block. Whether a database table has the block's
// columns is answered when the table is opened, still before a row is read.
func CheckDelivery(t contract.Target, fields []frame.Field) error {
	d := t.Deliver
	if d == nil || fields == nil {
		// No schema yet is answered again when the delivery opens, with the
		// fields the block actually produced.
		return nil
	}
	have := make(map[string]bool, len(fields))
	for _, f := range fields {
		have[f.Name] = true
	}
	switch {
	case d.Kind == contract.DeliverFile && d.Format == contract.DeliverFixedWidth:
		var missing, extra []string
		for _, f := range fields {
			if _, ok := d.Widths[f.Name]; !ok {
				missing = append(missing, f.Name)
			}
		}
		for n := range d.Widths {
			if !have[n] {
				extra = append(extra, n)
			}
		}
		sort.Strings(extra)
		if len(missing) > 0 {
			return fmt.Errorf("DELIVER_INVALID: the fixed-width file %s declares no width for %s of block %q",
				d.Path, strings.Join(quoteAll(missing), ", "), t.Block)
		}
		if len(extra) > 0 {
			return fmt.Errorf("DELIVER_INVALID: the fixed-width file %s declares a width for %s, which block %q does not have",
				d.Path, strings.Join(quoteAll(extra), ", "), t.Block)
		}
	case d.Kind == contract.DeliverKafka && d.Key != "":
		if !have[d.Key] {
			return fmt.Errorf("DELIVER_INVALID: the kafka key %q is not a column of block %q", d.Key, t.Block)
		}
	}
	return nil
}

func quoteAll(names []string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = fmt.Sprintf("%q", n)
	}
	return out
}
