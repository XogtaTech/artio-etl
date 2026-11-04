package contract

import (
	"strings"
	"time"
)

// The generic polled change-table cdc driver ("changetable") reads a table that
// the source database's own replication capture, or triggers the customer
// maintains, fill with one row per change: DB2 SQL Replication's CD tables
// (layout "db2-sqlrep"), a Teradata journal table, a home-grown audit table
// (layout "generic"). docs/CDC.md has the layouts and the trigger templates.

// ChangeTableLayouts are the values of source.layout.
var ChangeTableLayouts = map[string]bool{"db2-sqlrep": true, "generic": true}

// ChangeOps maps the codes of a change table's operation column to what they
// mean. Codes are compared as text, so a numeric column is written as strings
// ("2", "4").
type ChangeOps struct {
	Insert []string `json:"insert,omitempty"`
	Update []string `json:"update,omitempty"`
	Delete []string `json:"delete,omitempty"`
	// UpdateBefore are the codes of a row that is an update's old image, for a
	// table that writes an update as two rows (beforeRow).
	UpdateBefore []string `json:"updateBefore,omitempty"`
}

// changeTableFieldsSet says any of the changetable driver's own fields is given.
func changeTableFieldsSet(s Source) bool {
	return s.ChangeTable != "" || s.Layout != "" || s.OpColumn != "" || s.Ops != nil || s.SeqColumn != "" ||
		s.TxColumn != "" || s.OrderColumn != "" || s.TsColumn != "" || s.BeforePrefix != "" || s.BeforeRow || s.BaseTable != ""
}

// validateChangeTable checks the changetable driver's own fields, and that no
// other driver is given them.
func validateChangeTable(s Source, sp string) error {
	if s.Driver != "changetable" {
		if changeTableFieldsSet(s) {
			return errAt("INVALID_CHANGETABLE_FIELD", sp,
				"changeTable, layout, opColumn, ops, seqColumn, txColumn, orderColumn, tsColumn, beforePrefix, beforeRow and baseTable belong to a changetable source, not %q", s.Driver)
		}
		return nil
	}
	if s.PollInterval != "" {
		if d, err := time.ParseDuration(s.PollInterval); err != nil || d < 50*time.Millisecond {
			return errAt("INVALID_POLL_INTERVAL", sp+"/pollInterval", "%q is not a duration of at least 50ms, like \"500ms\" or \"2s\"", s.PollInterval)
		}
	}
	if !ChangeTableLayouts[s.Layout] {
		return errAt("INVALID_LAYOUT", sp+"/layout", "a changetable source names its layout: db2-sqlrep or generic, not %q", s.Layout)
	}
	names := map[string]string{
		"changeTable": s.ChangeTable, "opColumn": s.OpColumn, "seqColumn": s.SeqColumn, "txColumn": s.TxColumn,
		"orderColumn": s.OrderColumn, "tsColumn": s.TsColumn, "beforePrefix": s.BeforePrefix, "baseTable": s.BaseTable,
	}
	for field, v := range names {
		if strings.ContainsAny(v, "\"'`;()[] \t\r\n") {
			return errAt("INVALID_CHANGETABLE_FIELD", sp+"/"+field, "%q is not a name this engine will put in a query; quotes, spaces, semicolons, brackets and parentheses are not part of one", v)
		}
	}
	if s.Layout == "generic" {
		if s.ChangeTable == "" {
			return errAt("MISSING_CHANGE_TABLE", sp+"/changeTable", "a generic changetable source names its change table")
		}
		if s.OpColumn == "" || s.SeqColumn == "" {
			return errAt("MISSING_CHANGETABLE_FIELD", sp, "a generic changetable source names opColumn and seqColumn")
		}
		if s.Ops == nil || len(s.Ops.Insert) == 0 || len(s.Ops.Update) == 0 || len(s.Ops.Delete) == 0 {
			return errAt("MISSING_CHANGETABLE_FIELD", sp+"/ops", "a generic changetable source says which operation codes are inserts, updates and deletes: ops {insert, update, delete}")
		}
	}
	if s.BeforeRow && s.BeforePrefix != "" {
		return errAt("INVALID_CHANGETABLE_FIELD", sp, "beforeRow and beforePrefix are two ways to carry an update's old image; give one")
	}
	if s.BeforeRow && (s.Ops == nil || len(s.Ops.UpdateBefore) == 0) {
		return errAt("MISSING_CHANGETABLE_FIELD", sp+"/ops/updateBefore", "beforeRow says an update's old image is a row of its own: ops.updateBefore names its operation codes")
	}
	if s.Ops != nil && len(s.Ops.UpdateBefore) > 0 && !s.BeforeRow {
		return errAt("INVALID_CHANGETABLE_FIELD", sp+"/ops/updateBefore", "ops.updateBefore is for a table with beforeRow: true")
	}
	if s.Ops != nil {
		seen := map[string]string{}
		for kind, codes := range map[string][]string{"insert": s.Ops.Insert, "update": s.Ops.Update, "delete": s.Ops.Delete, "updateBefore": s.Ops.UpdateBefore} {
			for _, c := range codes {
				if prev, dup := seen[c]; dup {
					return errAt("INVALID_CHANGETABLE_FIELD", sp+"/ops", "the code %q is both %s and %s", c, prev, kind)
				}
				seen[c] = kind
			}
		}
	}
	return nil
}
