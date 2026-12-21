package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/deliver"
	"github.com/xogtatech/artio-etl/internal/reveal"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// deliverLake is raw.card_txn written in three commits of two rows, so the
// read yields more than one batch and a reveal can fail after the first.
func deliverLake(t *testing.T) sources.Catalogs {
	t.Helper()
	ctx := context.Background()
	cats := sources.Catalogs{"lake": {Kind: "hadoop", Warehouse: t.TempDir(), Access: "readwrite"}}
	cat, _, err := cats.OpenForWrite(ctx, "lake")
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"raw"}, nil); err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "txn_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "card_number", Type: iceberg.PrimitiveTypes.String},
	)
	as := arrow.NewSchema([]arrow.Field{
		{Name: "txn_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "card_number", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"raw", "card_txn"}, schema)
	if err != nil {
		t.Fatal(err)
	}
	for c := int64(0); c < 3; c++ {
		b := array.NewRecordBuilder(memory.DefaultAllocator, as)
		for i := int64(1); i <= 2; i++ {
			id := c*2 + i
			b.Field(0).(*array.Int64Builder).Append(id)
			b.Field(1).(*array.StringBuilder).Append(fmt.Sprintf("tok%d", id))
		}
		rec := b.NewRecord()
		rdr, _ := array.NewRecordReader(as, []arrow.Record{rec})
		txn := tbl.NewTransaction()
		if err := txn.Append(ctx, rdr, nil); err != nil {
			t.Fatal(err)
		}
		if tbl, err = txn.Commit(ctx); err != nil {
			t.Fatal(err)
		}
	}
	return cats
}

// countingVault answers detokenise requests with X-Request-Id and refuses
// every request after the first allow of them (allow < 0 never refuses).
type countingVault struct {
	mu    sync.Mutex
	n     int
	allow int
}

func (v *countingVault) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Tokens []string `json:"tokens"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	v.mu.Lock()
	v.n++
	n := v.n
	v.mu.Unlock()
	w.Header().Set("X-Request-Id", fmt.Sprintf("req-%d", n))
	if v.allow >= 0 && n > v.allow {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"reveal refused","reason":"volume"}`))
		return
	}
	out := make([]string, len(body.Tokens))
	for i, tok := range body.Tokens {
		out[i] = "41111111111" + strings.TrimPrefix(tok, "tok")
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"values": out})
}

func deliverEnv(t *testing.T, v http.Handler) {
	t.Helper()
	srv := httptest.NewServer(v)
	t.Cleanup(srv.Close)
	tok := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tok, []byte("workload-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(reveal.EnvCustodyURI, srv.URL)
	t.Setenv(reveal.EnvTokenFile, tok)
	t.Setenv(reveal.EnvAllowLoopbackHTTP, "1") // the fake vault is http on 127.0.0.1
	// One value per request, so the vault sees the stream a value at a time.
	t.Setenv(reveal.EnvBatch, "1")
	t.Setenv(reveal.EnvConcurrency, "1")
}

const deliverRunDoc = `{
  "version": "1.13",
  "pipeline": {
    "name": "chargebacks_out",
    "parameters": [{"name": "business_date", "type": "string"}],
    "blocks": [{
      "name": "out",
      "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.card_txn"},
      "columns": [
        {"name": "txn_id", "type": "bigint", "keep": true},
        {"name": "card_number", "type": "string", "keep": true,
         "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}}
      ]
    }],
    "targets": [%TARGETS%]
  }
}`

func runDelivery(t *testing.T, cats sources.Catalogs, base string, dryRun bool, targets ...string) (*Result, error) {
	t.Helper()
	doc, err := contract.Parse([]byte(strings.Replace(deliverRunDoc, "%TARGETS%", strings.Join(targets, ","), 1)))
	if err != nil {
		t.Fatal(err)
	}
	conns := &contract.Connections{Connections: map[string]contract.Connection{
		"settlement_files": {Driver: "file", BasePath: base, Egress: "permitted"},
	}}
	return Run(doc, Options{
		Catalogs: cats, Connections: conns, Warehouse: t.TempDir(), Format: "csv", DryRun: dryRun,
		Params: map[string]string{"business_date": "2026-12-19"},
	})
}

func files(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			rel, _ := filepath.Rel(dir, p)
			out = append(out, filepath.ToSlash(rel))
		}
		return nil
	})
	return out
}

const csvDelivery = `{"block": "out", "deliver": {"connection": "settlement_files", "kind": "file",
  "path": "chargebacks/${business_date}.csv", "format": "csv", "mode": "create"}}`

// A delivery reveals, stages and commits: the file appears under its final
// name, holding clear values, and the result accounts for every request the
// vault answered.
func TestADeliveryCommitsClearValuesAndAccountsForTheReveal(t *testing.T) {
	cats := deliverLake(t)
	v := &countingVault{allow: -1}
	deliverEnv(t, v)
	base := t.TempDir()
	res, err := runDelivery(t, cats, base, false, csvDelivery) // nosemgrep: trailofbits.go.invalid-usage-of-modified-variable.invalid-usage-of-modified-variable -- test code
	if err != nil {
		t.Fatalf("run: %v %+v", err, res.Failure)
	}
	if got := files(t, base); len(got) != 1 || got[0] != "chargebacks/2026-12-19.csv" {
		t.Fatalf("files: %v", got)
	}
	b, _ := os.ReadFile(filepath.Join(base, "chargebacks/2026-12-19.csv"))
	lines := strings.Split(strings.TrimSpace(string(b)), "\r\n")
	if len(lines) != 7 || lines[0] != "txn_id,card_number" || !strings.Contains(string(b), "1,411111111111\r\n") {
		t.Fatalf("file:\n%s", b)
	}
	if strings.Contains(string(b), "tok") {
		t.Fatal("a token reached the delivery")
	}
	if len(res.Deliveries) != 1 || res.Deliveries[0].Status != deliver.StatusCommitted || res.Deliveries[0].RowCount != 6 ||
		res.Deliveries[0].Destination != "chargebacks/2026-12-19.csv" {
		t.Fatalf("deliveries %+v", res.Deliveries)
	}
	if len(res.Reveals) != 1 {
		t.Fatalf("reveals %+v", res.Reveals)
	}
	r := res.Reveals[0]
	if r.Block != "out" || r.Name != "card_number" || r.Column != "raw.card_txn.card_number" || r.Protection != "vault-token" ||
		r.Purpose != "chargeback" || r.Class != "pci" || r.Requests != 6 || r.Values != 6 || len(r.RequestIDs) != 6 || r.Failure != nil {
		t.Fatalf("reveal accounting %+v", r)
	}
	raw, _ := json.Marshal(res)
	for _, leak := range []string{"411111111111", "tok1", "workload-token"} {
		if strings.Contains(string(raw), leak) {
			t.Fatalf("the result carries %q: %s", leak, raw)
		}
	}
}

// A vault that refuses part-way through the stream fails the run, and the
// destination holds nothing: no file under the final name, no partial.
func TestARevealRefusedMidStreamLeavesNothingAtTheDestination(t *testing.T) {
	cats := deliverLake(t)
	// Two source batches are answered and the third refused. One request at
	// a time keeps the stream at most two batches ahead of the writer, so
	// the third is asked for only once the first has gone downstream.
	v := &countingVault{allow: 4}
	deliverEnv(t, v)
	t.Setenv(reveal.EnvConcurrency, "1")
	base := t.TempDir()
	res, err := runDelivery(t, cats, base, false, csvDelivery)
	if err == nil {
		t.Fatal("the run succeeded past a refusal")
	}
	if res.Failure == nil || res.Failure.Code != reveal.CodeRefused {
		t.Fatalf("failure %+v", res.Failure)
	}
	if got := files(t, base); len(got) != 0 {
		t.Fatalf("the destination holds %v", got)
	}
	if len(res.Deliveries) != 1 || res.Deliveries[0].Status != deliver.StatusAborted {
		t.Fatalf("deliveries %+v", res.Deliveries)
	}
	// The refusal recorded is one the vault refused.
	r := res.Reveals[0]
	if r.Requests != 4 || len(r.RequestIDs) != 4 || r.Failure == nil || r.Failure.RequestID == "" ||
		slices.Contains(r.RequestIDs, r.Failure.RequestID) ||
		r.Failure.Status != http.StatusForbidden || r.Failure.Reason != "volume" || r.Failure.Code != reveal.CodeRefused {
		t.Fatalf("reveal accounting %+v %+v", r, r.Failure)
	}
	named := false
	for _, id := range r.RefusedRequestIDs {
		named = named || strings.Contains(res.Failure.Message, "request id "+id)
	}
	if !named || !slices.Contains(r.RefusedRequestIDs, r.Failure.RequestID) {
		t.Fatalf("the failure does not name a refused request: %s (refused %v)", res.Failure.Message, r.RefusedRequestIDs)
	}
}

// Nothing commits until every target has been written: a later delivery
// that fails leaves an earlier one uncommitted.
func TestDeliveriesCommitOnlyAfterEveryTarget(t *testing.T) {
	cats := deliverLake(t)
	deliverEnv(t, &countingVault{allow: -1})
	base := t.TempDir()
	narrow := `{"block": "out", "deliver": {"connection": "settlement_files", "kind": "file", "path": "narrow.txt",
	  "format": "fixed-width", "widths": {"txn_id": 4, "card_number": 8}, "mode": "create"}}`
	res, err := runDelivery(t, cats, base, false, csvDelivery, narrow)
	if err == nil {
		t.Fatal("a value wider than its fixed width was delivered")
	}
	if res.Failure.Code != deliver.CodeRefused || res.Failure.Pointer != "/pipeline/targets/1" || res.Failure.Retryable {
		t.Fatalf("failure %+v", res.Failure)
	}
	if got := files(t, base); len(got) != 0 {
		t.Fatalf("the destination holds %v", got)
	}
	for _, d := range res.Deliveries {
		if d.Status != deliver.StatusAborted {
			t.Fatalf("deliveries %+v", res.Deliveries)
		}
	}
}

// A file that exists refuses a create before anything is read or revealed.
func TestACreateOverAnExistingFileIsRefusedBeforeAnyReveal(t *testing.T) {
	cats := deliverLake(t)
	v := &countingVault{allow: -1}
	deliverEnv(t, v)
	base := t.TempDir()
	if err := os.MkdirAll(filepath.Join(base, "chargebacks"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "chargebacks/2026-12-19.csv"), []byte("theirs"), 0o644); err != nil {
		t.Fatal(err)
	}
	res, err := runDelivery(t, cats, base, false, csvDelivery)
	if err == nil || res.Failure.Code != deliver.CodeRefused {
		t.Fatalf("%v %+v", err, res.Failure)
	}
	if v.n != 0 {
		t.Fatalf("the vault was asked %d times for a delivery that could not be made", v.n)
	}
}

// A dry run opens no destination and writes nothing.
func TestADryRunDeliversNothing(t *testing.T) {
	cats := deliverLake(t)
	deliverEnv(t, &countingVault{allow: -1})
	base := t.TempDir()
	res, err := runDelivery(t, cats, base, true, csvDelivery) // nosemgrep: trailofbits.go.invalid-usage-of-modified-variable.invalid-usage-of-modified-variable -- test code
	if err != nil {
		t.Fatalf("%v %+v", err, res.Failure)
	}
	if got := files(t, base); len(got) != 0 {
		t.Fatalf("a dry run wrote %v", got)
	}
	if len(res.Deliveries) != 1 || res.Deliveries[0].Status != deliver.StatusDryRun || res.Deliveries[0].RowCount != 6 {
		t.Fatalf("deliveries %+v", res.Deliveries)
	}
}

// A commit that fails after an earlier delivery committed is not retryable:
// a retry would make the earlier append a second time. It is when the
// earlier delivery replaces, which a retry makes again without duplicating.
func TestACommitFailingAfterAnotherCommittedIsNotRetriedBlindly(t *testing.T) {
	for _, tc := range []struct {
		firstMode string
		retryable bool
	}{{"create", false}, {"replace", true}} {
		t.Run(tc.firstMode, func(t *testing.T) {
			cats := deliverLake(t)
			deliverEnv(t, &countingVault{allow: -1})
			base := t.TempDir()
			// The second delivery's final name is a directory with a file
			// in it, so its rename fails at the commit, after the first
			// has committed.
			if err := os.MkdirAll(filepath.Join(base, "blocked.csv", "x"), 0o755); err != nil {
				t.Fatal(err)
			}
			first := strings.Replace(csvDelivery, `"mode": "create"`, `"mode": "`+tc.firstMode+`"`, 1)
			blocked := `{"block": "out", "deliver": {"connection": "settlement_files", "kind": "file",
			  "path": "blocked.csv", "format": "csv", "mode": "replace"}}`
			res, err := runDelivery(t, cats, base, false, first, blocked)
			if err == nil {
				t.Fatal("the blocked delivery committed")
			}
			if res.Failure.Code != deliver.CodeFailed || res.Failure.Pointer != "/pipeline/targets/1" || res.Failure.Retryable != tc.retryable {
				t.Fatalf("failure %+v", res.Failure)
			}
			if len(res.Deliveries) != 2 || res.Deliveries[0].Status != deliver.StatusCommitted ||
				res.Deliveries[1].Status != deliver.StatusAborted || !res.Deliveries[1].Reconciled {
				t.Fatalf("deliveries %+v", res.Deliveries)
			}
			if !res.Deliveries[0].CarriesRevealed || res.Deliveries[0].DeliveryID != "chargebacks_out/"+res.RunID+"/0" {
				t.Fatalf("evidence %+v", res.Deliveries[0])
			}
		})
	}
}
