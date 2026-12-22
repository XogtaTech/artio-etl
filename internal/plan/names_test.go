package plan

import (
	"errors"
	"strings"
	"testing"

	"github.com/xogtatech/artio-etl/internal/contract"
)

// L1-1 for a cdc document: the names a merge reads are checked against what
// the block projects, with the batch plan's NameError. A block that marks
// columns keep projects those (by their output name) and the change columns
// the merge asks for; one that marks none projects every column it declares.
// Names compare exactly, as the merge finds them.
func TestCheckCDCNames(t *testing.T) {
	doc := func(cols, load string) *contract.Document {
		t.Helper()
		d, err := contract.Parse([]byte(`{"version":"1.13","pipeline":{"name":"p","blocks":[{"name":"orders",
 "source":{"kind":"cdc","connection":"pg","driver":"postgres","table":"public.orders","publication":"pub","slot":"s"},
 "columns":[` + cols + `]}],"joins":[],
 "targets":[{"block":"orders","catalog":"lake","table":"db.orders","format":"iceberg","load":` + load + `}]}}`))
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	const keepID = `{"name":"id","type":"bigint","keep":true},{"name":"region","type":"string","keep":false},{"name":"amt","type":"bigint","keep":true,"alias":"amount"}`
	cdcLoad := func(keys, op, seq string) string {
		return `{"mode":"cdc","keys":[` + keys + `],"operationColumn":"` + op + `","sequenceColumn":"` + seq + `",
   "operations":{"insert":["I"],"update":["U"],"delete":["D"]},"deleteMode":"hard"}`
	}
	scd2 := `{"mode":"scd2","keys":["id"],"trackedColumns":["amount","region"],"deletes":{"detectedBy":"operation","operationColumn":"_cdc_op","codes":["D"]}}`
	for _, c := range []struct {
		cols, load, ptr, block string
	}{
		{keepID, cdcLoad(`"id"`, "_cdc_op", "_cdc_seq"), "", ""},
		{keepID, cdcLoad(`"amount"`, "_cdc_op", "_cdc_seq"), "", ""},
		{keepID, cdcLoad(`"region"`, "_cdc_op", "_cdc_seq"), "/pipeline/targets/0/load/keys/0", "orders"},
		{keepID, cdcLoad(`"ID"`, "_cdc_op", "_cdc_seq"), "/pipeline/targets/0/load/keys/0", ""},
		{keepID, cdcLoad(`"amt"`, "_cdc_op", "_cdc_seq"), "/pipeline/targets/0/load/keys/0", ""},
		{keepID, cdcLoad(`"id"`, "region", "_cdc_seq"), "/pipeline/targets/0/load/operationColumn", "orders"},
		{keepID, cdcLoad(`"id"`, "_cdc_op", "region"), "/pipeline/targets/0/load/sequenceColumn", "orders"},
		{keepID, scd2, "/pipeline/targets/0/load/trackedColumns/1", "orders"},
		{`{"name":"id","type":"bigint"},{"name":"region","type":"string"}`, cdcLoad(`"region"`, "_cdc_op", "_cdc_seq"), "", ""},
	} {
		err := CheckCDCNames(doc(c.cols, c.load))
		if c.ptr == "" {
			if err != nil {
				t.Errorf("%s: %v", c.load, err)
			}
			continue
		}
		var named *NameError
		if !errors.As(err, &named) || named.Pointer != c.ptr || named.Block != c.block || named.Step != "the target of orders" ||
			!strings.HasPrefix(err.Error(), "COLUMN_NOT_FOUND: "+c.ptr+": the target of orders names ") {
			t.Errorf("%s: %v", c.load, err)
		}
	}
}
