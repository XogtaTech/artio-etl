package runner

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/sources"
)

// TestGapsFunctionFindings runs, one column at a time, the expressions the
// function-heavy round found the engine cannot run or runs wrongly, over the
// lake the round's test built, and logs what each did. It asserts nothing: the
// point is that the list is reproducible, and when one of them is fixed its
// line changes from PANIC or ERR to ok.
//
//	SNOOK_GAPS_ROWS=5000000 SNOOK_GAPS_DIR=/tmp/gaps-fn go test ./internal/runner/ -run GapsFunctionFindings -v -count=1
//
// Types are read back from the written Parquet by scripts, not here; the two
// type findings (coalesce and its aliases answering a string for a bigint) are
// visible in the output file's schema.
func TestGapsFunctionFindings(t *testing.T) {
	if os.Getenv("SNOOK_GAPS_ROWS") == "" || os.Getenv("SNOOK_GAPS_DIR") == "" {
		t.Skip("set SNOOK_GAPS_ROWS and SNOOK_GAPS_DIR (a lake the function round built)")
	}
	dir := os.Getenv("SNOOK_GAPS_DIR")
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: filepath.Join(dir, "lake"), Access: "readwrite"}}
	probes := []contract.Column{
		tx("price", "cast_decimal", "cast", lit("decimal(12,2)")),
		tx("price", "try_cast_decimal", "try_cast", lit("decimal(12,2)")),
		tx("price", "decimal_fn", "decimal", lit(12), lit(2)),
		tx("payload", "json_object_keys", "json_object_keys"),
		tx("payload", "json_tuple_one_field", "json_tuple", lit("k")),
		tx("email", "split", "split", lit("@")),
		tx("amount_cents", "coalesce_bigint", "coalesce", lit(0)),
		tx("amount_cents", "nvl_bigint", "nvl", lit(0)),
		tx("amount_cents", "nullif_bigint", "nullif", lit(0)),
		win("amount_cents", "sum_over_window", "sum", []string{"cust_id"}, fnByTime),
		win("amount_cents", "avg_over_window", "avg", []string{"cust_id"}, fnByTime),
	}
	for _, c := range probes {
		t.Run(c.Alias, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Logf("FINDING %s: PANIC %v", c.Alias, r)
				}
			}()
			d := fnDoc("finding", []contract.Block{fnEvents([]string{"event_id < 3000"},
				keep("event_id"), keep("price"), keep("cust_id"), keep("updated_at"), c)}, nil, "df_events")
			res, err := Run(d, Options{Catalogs: cats, Warehouse: t.TempDir(), Format: "parquet"})
			switch {
			case err != nil:
				t.Logf("FINDING %s: ERR %v", c.Alias, err)
			case res.Status != "succeeded":
				t.Logf("FINDING %s: FAIL %+v", c.Alias, res.Failure)
			default:
				t.Logf("FINDING %s: ran", c.Alias)
			}
		})
	}
}
