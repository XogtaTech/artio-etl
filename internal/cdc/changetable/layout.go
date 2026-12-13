// Package changetable is the generic polled change-table cdc driver. It reads a
// table that something other than this engine fills with one row per change,
// and turns those rows into the change stream every other driver delivers.
//
// # Why it exists
//
// DB2 LUW, DB2 for z/OS and Teradata do not expose their log through SQL. What
// does work, and what Debezium's DB2 connector does, is the change table the
// database's own replication capture maintains (DB2 SQL Replication's ASN
// capture writes CD tables), or the table a trigger the customer owns writes
// (a Teradata journal, a home-grown audit table). This driver polls any such
// table over any connection the engine can open.
//
// # Layouts
//
// "db2-sqlrep" presets the ASN convention for a CD table: IBMSNAP_OPERATION
// (I, U, D), IBMSNAP_COMMITSEQ (the commit sequence, shared by every row of a
// transaction, so also the transaction column), IBMSNAP_INTENTSEQ (the order of
// rows inside it), IBMSNAP_LOGMARKER (the commit time) and, when the
// registration has BEFORE_IMG_PREFIX, the prefixed before-image columns. The CD
// table is looked up in ASN.IBMSNAP_REGISTER when the document does not name it.
// "generic" takes every one of these from the document.
//
// # Offsets, batches, ordering
//
// The offset is the sequence column's value of the last transaction handed
// over. A transaction is the rows that share a txColumn value (or, with no
// txColumn, the rows that share a sequence value: with none, one row is one
// transaction); the rows of one transaction must be consecutive in sequence
// order, which a sequence assigned at commit gives and the trigger templates
// in docs/CDC.md arrange. A batch is never cut inside one.
package changetable

import (
	"encoding/json"
	"strings"

	"github.com/xogtatech/artio-etl/internal/cdc"
)

// DriverName is the contract's source.driver.
const DriverName = "changetable"

// The option keys this driver reads, in cdc.Options beside the shared
// cdc.OptPollInterval and cdc.OptOnNewColumn. The runner fills them from the
// block's typed fields (cdcserve.CDCSourceOptions).
const (
	OptChangeTable  = "changeTable"
	OptLayout       = "layout"
	OptOpColumn     = "opColumn"
	OptSeqColumn    = "seqColumn"
	OptTxColumn     = "txColumn"
	OptOrderColumn  = "orderColumn"
	OptTsColumn     = "tsColumn"
	OptBeforePrefix = "beforePrefix"
	OptBeforeRow    = "beforeRow"
	OptBaseTable    = "baseTable"
	OptOpsInsert    = "ops.insert"
	OptOpsUpdate    = "ops.update"
	OptOpsDelete    = "ops.delete"
	OptOpsBefore    = "ops.updateBefore"
)

// EncodeCodes writes a list of operation codes as an option value.
func EncodeCodes(codes []string) string {
	if len(codes) == 0 {
		return ""
	}
	b, _ := json.Marshal(codes)
	return string(b)
}

func decodeCodes(opts cdc.Options, key string) ([]string, error) {
	v := opts.Get(key)
	if v == "" {
		return nil, nil
	}
	var out []string
	if err := json.Unmarshal([]byte(v), &out); err != nil {
		return nil, cdc.Errorf(cdc.ErrOptionInvalid, "option %q of the %s driver is %q; it is a list of operation codes", key, DriverName, v)
	}
	return out, nil
}

// opClass is what a change row's operation code means.
type opClass uint8

const (
	classInsert opClass = iota + 1
	classUpdate
	classDelete
	classBefore // an update's old image, as a row of its own
)

func (c opClass) String() string {
	return [...]string{"", "insert", "update", "delete", "update-before"}[c]
}

// layout is the change table's shape: which column is which. Names are as the
// document gave them; the connector matches them to the table's own spelling
// without regard to case.
type layout struct {
	db2          bool
	changeTable  string // "" for db2-sqlrep means: look it up in the register
	baseTable    string // "" means the block's table
	opCol        string
	seqCol       string
	txCol        string // "" means: rows that share a sequence value
	orderCol     string
	tsCol        string
	beforePrefix string
	beforeRow    bool
	ops          map[string]opClass
}

// Preset values of the db2-sqlrep layout.
const (
	db2Op     = "IBMSNAP_OPERATION"
	db2Seq    = "IBMSNAP_COMMITSEQ"
	db2Order  = "IBMSNAP_INTENTSEQ"
	db2Ts     = "IBMSNAP_LOGMARKER"
	db2Prefix = "IBMSNAP_"
)

// resolveLayout reads the layout from the options: a preset for db2-sqlrep,
// overridable field by field, and everything from the document for generic.
func resolveLayout(opts cdc.Options) (layout, error) {
	name, err := opts.Oneof(DriverName, OptLayout, "", "db2-sqlrep", "generic")
	if err != nil {
		return layout{}, err
	}
	if name == "" {
		return layout{}, cdc.Errorf(cdc.ErrOptionMissing, "the %s driver needs the option %q (db2-sqlrep or generic) and the document did not give it", DriverName, OptLayout)
	}
	l := layout{
		db2:          name == "db2-sqlrep",
		changeTable:  opts.Get(OptChangeTable),
		baseTable:    opts.Get(OptBaseTable),
		opCol:        opts.Get(OptOpColumn),
		seqCol:       opts.Get(OptSeqColumn),
		txCol:        opts.Get(OptTxColumn),
		orderCol:     opts.Get(OptOrderColumn),
		tsCol:        opts.Get(OptTsColumn),
		beforePrefix: opts.Get(OptBeforePrefix),
		beforeRow:    strings.EqualFold(opts.Get(OptBeforeRow), "true"),
		ops:          map[string]opClass{},
	}
	if l.db2 {
		def := func(dst *string, v string) {
			if *dst == "" {
				*dst = v
			}
		}
		def(&l.opCol, db2Op)
		def(&l.seqCol, db2Seq)
		def(&l.txCol, db2Seq)
		def(&l.orderCol, db2Order)
		def(&l.tsCol, db2Ts)
	} else {
		if l.changeTable == "" {
			return layout{}, cdc.Errorf(cdc.ErrOptionMissing, "the %s driver needs the option %q and the document did not give it", DriverName, OptChangeTable)
		}
		if _, err := opts.Require(DriverName, OptOpColumn); err != nil {
			return layout{}, err
		}
		if _, err := opts.Require(DriverName, OptSeqColumn); err != nil {
			return layout{}, err
		}
	}
	for _, c := range []struct {
		key   string
		class opClass
		def   []string
	}{
		{OptOpsInsert, classInsert, []string{"I"}},
		{OptOpsUpdate, classUpdate, []string{"U"}},
		{OptOpsDelete, classDelete, []string{"D"}},
		{OptOpsBefore, classBefore, nil},
	} {
		codes, err := decodeCodes(opts, c.key)
		if err != nil {
			return layout{}, err
		}
		if len(codes) == 0 && l.db2 {
			codes = c.def
		}
		for _, code := range codes {
			code = strings.TrimSpace(code)
			if prev, dup := l.ops[code]; dup && prev != c.class {
				return layout{}, cdc.Errorf(cdc.ErrOptionInvalid, "the operation code %q is both %s and %s", code, prev, c.class)
			}
			l.ops[code] = c.class
		}
	}
	for _, need := range []struct {
		class opClass
		key   string
	}{{classInsert, OptOpsInsert}, {classUpdate, OptOpsUpdate}, {classDelete, OptOpsDelete}} {
		if !l.has(need.class) {
			return layout{}, cdc.Errorf(cdc.ErrOptionMissing, "the %s driver needs the option %q (the operation codes that are %ss) and the document did not give it", DriverName, need.key, need.class)
		}
	}
	if l.beforeRow && !l.has(classBefore) {
		return layout{}, cdc.Errorf(cdc.ErrOptionMissing, "beforeRow says an update's old image is a row of its own; the driver needs %q, its operation codes", OptOpsBefore)
	}
	if l.beforeRow && l.beforePrefix != "" {
		return layout{}, cdc.Errorf(cdc.ErrOptionInvalid, "beforeRow and beforePrefix are two ways to carry an update's old image; give one")
	}
	return l, nil
}

func (l layout) has(c opClass) bool {
	for _, v := range l.ops {
		if v == c {
			return true
		}
	}
	return false
}

// classify is the meaning of an operation code, and false for one the layout
// does not name.
func (l layout) classify(code string) (opClass, bool) {
	c, ok := l.ops[strings.TrimSpace(code)]
	return c, ok
}
