package cdcserve

import (
	"testing"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/cdc/changetable"
	"github.com/xogtatech/artio-etl/internal/contract"
)

// The typed fields of a changetable source reach the driver as its options,
// and the driver reads a layout from them.
func TestChangeTableFieldsReachTheDriver(t *testing.T) {
	s := contract.Source{Kind: "cdc", Driver: "changetable", Table: "APP.ORDERS", PollInterval: "250ms", OnNewColumn: "ignore",
		ChangeTable: "APP.ORDERS_J", Layout: "generic", OpColumn: "op", SeqColumn: "seq", TxColumn: "tx", OrderColumn: "ord",
		TsColumn: "ts", BeforeRow: true, BaseTable: "APP.ORDERS_V",
		Ops: &contract.ChangeOps{Insert: []string{"2"}, Update: []string{"4"}, Delete: []string{"1"}, UpdateBefore: []string{"3"}}}
	o := CDCSourceOptions(s)
	for k, want := range map[string]string{
		changetable.OptChangeTable: "APP.ORDERS_J", changetable.OptLayout: "generic", changetable.OptOpColumn: "op", changetable.OptSeqColumn: "seq",
		changetable.OptTxColumn: "tx", changetable.OptOrderColumn: "ord", changetable.OptTsColumn: "ts", changetable.OptBeforeRow: "true",
		changetable.OptBaseTable: "APP.ORDERS_V", cdc.OptPollInterval: "250ms", cdc.OptOnNewColumn: "ignore",
		changetable.OptOpsInsert: `["2"]`, changetable.OptOpsUpdate: `["4"]`, changetable.OptOpsDelete: `["1"]`, changetable.OptOpsBefore: `["3"]`,
	} {
		if o[k] != want {
			t.Errorf("%s = %q, want %q", k, o[k], want)
		}
	}
	if _, has := o[changetable.OptBeforePrefix]; has {
		t.Error("an empty field is not an option")
	}
	// Another driver's source carries none of them.
	if p := CDCSourceOptions(contract.Source{Kind: "cdc", Driver: "postgres", Table: "public.t"}); len(p) != 0 {
		t.Errorf("postgres options = %v", p)
	}
}
