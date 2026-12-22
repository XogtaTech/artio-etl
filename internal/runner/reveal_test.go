package runner

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/plan"
	"github.com/xogtatech/artio-etl/internal/reveal"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// revealLake is a hadoop catalog holding raw.cards: what an extract lands
// after protecting it. card_number is a vault token, email a Keyring
// envelope under the customer's key; row 3's card is null and row 4's email
// is empty, and both must stay as they are.
func revealLake(t *testing.T) sources.Catalogs {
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
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "customer_id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 3, Name: "card_number", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 4, Name: "email", Type: iceberg.PrimitiveTypes.String},
	)
	as := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "customer_id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "card_number", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "email", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	ids := b.Field(0).(*array.Int64Builder)
	cust := b.Field(1).(*array.Int64Builder)
	card := b.Field(2).(*array.StringBuilder)
	email := b.Field(3).(*array.StringBuilder)
	for i := int64(1); i <= 4; i++ {
		ids.Append(i)
		cust.Append(100 + i%2)
		if i == 3 {
			card.AppendNull()
		} else {
			card.Append("tok" + string(rune('0'+i%3)))
		}
		if i == 4 {
			email.Append("")
		} else {
			email.Append("enc:k:" + string(rune('a'+i)))
		}
	}
	rec := b.NewRecord()
	tbl, err := cat.CreateTable(ctx, icetable.Identifier{"raw", "cards"}, schema)
	if err != nil {
		t.Fatal(err)
	}
	rdr, _ := array.NewRecordReader(as, []arrow.Record{rec})
	txn := tbl.NewTransaction()
	if err := txn.Append(ctx, rdr, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := txn.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return cats
}

// The document delivers to a local directory: clear values go to a file
// delivery on the run host, never to a table landed in the lake (egress).
const revealRunDoc = `{
  "version": "1.13",
  "pipeline": {
    "name": "reveal_cards",
    "blocks": [{
      "name": "df_cards",
      "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"},
      "columns": [
        {"name": "id", "type": "bigint", "keep": true},
        {"name": "customer_id", "type": "bigint", "keep": true},
        {"name": "card_number", "type": "string", "keep": true,
         "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}},
        {"name": "email", "type": "string", "keep": true,
         "reveal": {"protection": "encrypt", "purpose": "chargeback", "class": "pii",
                    "column": "crm.customer.email", "subjectColumn": "customer_id", "subjectType": "customer"}}
      ]
    }]%JOINS%,
    "targets": [{"block": "%TARGET%", "deliver": {"connection": "out", "kind": "file",
                 "path": "out.csv", "format": "csv", "mode": "create"}}]
  }
}`

type revealVault struct {
	mu      sync.Mutex
	bodies  []map[string]any
	refuse  bool
	answers int
}

func (v *revealVault) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body map[string]any
	_ = json.NewDecoder(r.Body).Decode(&body)
	body["path"] = r.URL.Path
	body["auth"] = r.Header.Get("Authorization")
	v.mu.Lock()
	v.bodies = append(v.bodies, body)
	v.mu.Unlock()
	if v.refuse {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"error":"reveal refused","reason":"purpose"}`))
		return
	}
	var out []string
	switch r.URL.Path {
	case reveal.DetokenizePath:
		for _, t := range body["tokens"].([]any) {
			out = append(out, "PAN-"+t.(string))
		}
	case reveal.DecryptPath:
		subj := body["subjects"].([]any)
		for i, x := range body["values"].([]any) {
			out = append(out, strings.TrimPrefix(x.(string), "enc:k:")+"@"+subj[i].(string))
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"values": out})
}

func revealEnv(t *testing.T, v *revealVault) {
	t.Helper()
	srv := httptest.NewServer(v)
	t.Cleanup(srv.Close)
	tok := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tok, []byte("workload-token"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(reveal.EnvCustodyURI, srv.URL)
	t.Setenv(reveal.EnvKeyringURI, srv.URL)
	t.Setenv(reveal.EnvTokenFile, tok)
	t.Setenv(reveal.EnvAllowLoopbackHTTP, "1") // the fake vault is http on 127.0.0.1
}

func runReveal(t *testing.T, cats sources.Catalogs, joins, target string) ([]string, *Result, error, string) {
	t.Helper()
	text := strings.NewReplacer("%JOINS%", joins, "%TARGET%", target).Replace(revealRunDoc)
	doc, err := contract.Parse([]byte(text))
	if err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	conns := &contract.Connections{Connections: map[string]contract.Connection{
		"out": {Driver: "file", BasePath: out},
	}}
	res, err := Run(doc, Options{Catalogs: cats, Connections: conns, Warehouse: t.TempDir(), Format: "csv"})
	var rows []string
	if fh, ferr := os.Open(filepath.Join(out, "out.csv")); ferr == nil {
		recs, _ := csv.NewReader(fh).ReadAll()
		fh.Close()
		for _, r := range recs[1:] {
			rows = append(rows, strings.Join(r, "|"))
		}
	}
	sort.Strings(rows)
	return rows, res, err, out
}

// A document that reveals reads the lake's tokens and envelopes and writes
// the clear values, asking each vault once per distinct value under the
// declared purpose, class and column, with the run's id and its token.
func TestARevealedColumnIsClearDownstream(t *testing.T) {
	cats := revealLake(t)
	v := &revealVault{}
	revealEnv(t, v)
	rows, res, err, _ := runReveal(t, cats, "", "df_cards")
	if err != nil {
		t.Fatalf("run: %v %+v", err, res.Failure)
	}
	want := []string{
		"1|101|PAN-tok1|b@customer:101",
		"2|100|PAN-tok2|c@customer:100",
		"3|101||d@customer:101",
		"4|100|PAN-tok1|",
	}
	if strings.Join(rows, "\n") != strings.Join(want, "\n") {
		t.Fatalf("rows\n%s\nwant\n%s", strings.Join(rows, "\n"), strings.Join(want, "\n"))
	}
	var sawToken, sawEnc bool
	for _, b := range v.bodies {
		if b["auth"] != "Bearer workload-token" || b["purpose"] != "chargeback" || b["query_id"] != res.RunID {
			t.Errorf("request %v", b)
		}
		switch b["path"] {
		case reveal.DetokenizePath:
			sawToken = true
			if b["column"] != "raw.cards.card_number" || b["class"] != "pci" || len(b["tokens"].([]any)) != 2 {
				t.Errorf("detokenize %v", b)
			}
		case reveal.DecryptPath:
			sawEnc = true
			if b["column"] != "crm.customer.email" || b["class"] != "pii" || len(b["values"].([]any)) != 3 {
				t.Errorf("decrypt %v", b)
			}
		}
	}
	if !sawToken || !sawEnc {
		t.Fatalf("calls %v", v.bodies)
	}
	// The run's side of the vault's audit: three cards held (one null), two
	// distinct sent in one request; three envelopes held (one empty), all
	// three distinct.
	wantCounts := []reveal.Count{
		{Column: "crm.customer.email", Vault: "keyring", Cells: 3, Sent: 3, Requests: 1},
		{Column: "raw.cards.card_number", Vault: "custody", Cells: 3, Sent: 2, Requests: 1},
	}
	if len(res.Reveal) != len(wantCounts) {
		t.Fatalf("reveal counts %+v", res.Reveal)
	}
	for i, w := range wantCounts {
		if res.Reveal[i] != w {
			t.Errorf("reveal count %d = %+v, want %+v", i, res.Reveal[i], w)
		}
	}
}

// A filter downstream of the block compares the clear value, and the planner
// never pushes it to the source, where the column still holds tokens.
func TestAFilterOnARevealedColumnFiltersClearValues(t *testing.T) {
	cats := revealLake(t)
	revealEnv(t, &revealVault{})
	joins := `, "joins": [{"name": "df_one", "type": "passthrough", "left": "df_cards",
	            "filters": ["card_number = 'PAN-tok1' AND id > 1"]}]`
	rows, res, err, _ := runReveal(t, cats, joins, "df_one")
	if err != nil {
		t.Fatalf("run: %v %+v", err, res.Failure)
	}
	if strings.Join(rows, ",") != "4|100|PAN-tok1|" {
		t.Fatalf("rows %v", rows)
	}

	doc, _ := contract.Parse([]byte(strings.NewReplacer("%JOINS%", joins, "%TARGET%", "df_one").Replace(revealRunDoc)))
	pl, err := plan.Build(doc, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pl.Pushed["df_cards"] {
		if strings.Contains(p, "card_number") {
			t.Errorf("a predicate on the revealed column was pushed to the source: %q", p)
		}
	}
	if len(pl.Pushed["df_cards"]) == 0 {
		t.Errorf("the predicate on id should still be pushed")
	}
	for _, e := range pl.EngineOnly["df_cards"] {
		for _, c := range e.Columns() {
			if c == "card_number" {
				t.Errorf("an engine-only predicate on the revealed column reached the scan")
			}
		}
	}
}

// A refusal fails the run with REVEAL_REFUSED and writes nothing: no token is
// passed through as if it were clear.
func TestARefusedRevealFailsTheRunAndWritesNothing(t *testing.T) {
	cats := revealLake(t)
	revealEnv(t, &revealVault{refuse: true})
	rows, res, err, out := runReveal(t, cats, "", "df_cards")
	if err == nil || res.Failure == nil || res.Failure.Code != reveal.CodeRefused || res.Failure.Retryable {
		t.Fatalf("err %v failure %+v", err, res.Failure)
	}
	if strings.Contains(res.Failure.Message, "tok") || !strings.Contains(res.Failure.Message, "reason purpose") {
		t.Errorf("message %q", res.Failure.Message)
	}
	if len(rows) != 0 {
		t.Fatalf("rows were written: %v", rows)
	}
	var written []string
	_ = filepath.Walk(out, func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			if b, _ := os.ReadFile(p); strings.Contains(string(b), "tok") {
				written = append(written, p)
			}
		}
		return nil
	})
	if len(written) != 0 {
		t.Fatalf("a token reached the output: %v", written)
	}
}

// Without a workload token the run is refused before any source opens.
func TestARevealWithoutAnIdentityIsRefusedBeforeReading(t *testing.T) {
	cats := revealLake(t)
	v := &revealVault{}
	revealEnv(t, v)
	t.Setenv(reveal.EnvTokenFile, "")
	_, res, err, _ := runReveal(t, cats, "", "df_cards")
	if err == nil || res.Failure.Code != reveal.CodeFailed || res.Failure.Retryable || !strings.Contains(err.Error(), reveal.EnvTokenFile) {
		t.Fatalf("err %v %+v", err, res.Failure)
	}
	if len(v.bodies) != 0 {
		t.Fatal("the vault was called")
	}
}

// Revealed values bound for the lake (a landed table, or a catalog no entry
// states is on premises) refuse the run before the vault is asked or a
// source opened; a connection the run's egress tightens does too.
func TestARevealBoundForAProtectedDestinationIsRefusedBeforeTheVault(t *testing.T) {
	cats := revealLake(t)
	v := &revealVault{}
	revealEnv(t, v)
	for _, c := range []struct {
		name, target, runEgress, why string
	}{
		{"landed", `"format": "csv", "table": "out", "load": {"mode": "overwrite"}`, "", "landed table out under --warehouse is protected"},
		{"catalog", `"format": "iceberg", "catalog": "lake", "table": "gold.cards", "load": {"mode": "overwrite"}`, "",
			`iceberg table gold.cards in catalog lake is protected (from the default, as catalogs entry "lake" does not state it is on premises)`},
		{"tightened", `"deliver": {"connection": "out", "kind": "file", "path": "out.csv", "format": "csv", "mode": "create"}`, "protected",
			"file out.csv on connection out is protected (from the run's --egress)"},
	} {
		t.Run(c.name, func(t *testing.T) {
			text := strings.Replace(revealRunDoc, "%JOINS%", "", 1)
			text = strings.Replace(text, `"deliver": {"connection": "out", "kind": "file",
                 "path": "out.csv", "format": "csv", "mode": "create"}`, c.target, 1)
			doc, err := contract.Parse([]byte(strings.Replace(text, "%TARGET%", "df_cards", 1)))
			if err != nil {
				t.Fatal(err)
			}
			conns := &contract.Connections{Connections: map[string]contract.Connection{
				"out": {Driver: "file", BasePath: t.TempDir()},
			}}
			res, err := Run(doc, Options{Catalogs: cats, Connections: conns, Warehouse: t.TempDir(), Format: "csv", Egress: c.runEgress})
			if err == nil || res.Failure.Code != "EGRESS_REFUSED" || res.Failure.Pointer != "/pipeline/targets/0" || res.Failure.Retryable ||
				!strings.Contains(err.Error(), c.why) || len(res.RowsRead) != 0 {
				t.Fatalf("err %v %+v", err, res.Failure)
			}
		})
	}
	if len(v.bodies) != 0 {
		t.Fatalf("the vault was asked %d times", len(v.bodies))
	}
}

// A catalog whose entry skips verifying its server is read, recorded in the
// result and warned; a malformed rest.tls.skip-verify refuses the run before
// anything is read.
func TestACatalogThatSkipsVerificationIsRecorded(t *testing.T) {
	doc, err := contract.Parse([]byte(`{"version": "1.12", "pipeline": {"name": "plain",
	  "blocks": [{"name": "cards", "source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"},
	    "columns": [{"name": "id", "type": "bigint", "keep": true}]}],
	  "targets": [{"block": "cards", "format": "csv", "table": "out", "load": {"mode": "overwrite"}}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	cats := revealLake(t)
	def := cats["lake"]
	def.Properties = map[string]string{sources.RESTSkipVerify: "true"}
	cats["lake"] = def
	res, err := Run(doc, Options{Catalogs: cats, Warehouse: t.TempDir(), Format: "csv"})
	if err != nil {
		t.Fatalf("%v %+v", err, res)
	}
	if len(res.Transport) != 1 || res.Transport[0].Catalog != "lake" || res.Transport[0].TLS != "unverified" {
		t.Fatalf("transport %+v", res.Transport)
	}
	def.Properties[sources.RESTSkipVerify] = "yes"
	cats["lake"] = def
	res, err = Run(doc, Options{Catalogs: cats, Warehouse: t.TempDir(), Format: "csv"})
	if err == nil || res == nil || res.Failure.Code != "UNSUPPORTED_CATALOG" || len(res.RowsRead) != 0 || !strings.Contains(err.Error(), `"yes"`) {
		t.Fatalf("%v %+v", err, res.Failure)
	}
}

// B-02 through a parameter: a block filter's placeholder is substituted as
// text, so a value can name a revealed column the document never mentions.
// The run answers egress again for the filter it will compile, and refuses
// before the vault is asked; the same document with a plain value runs.
func TestAParameterThatNamesARevealedColumnInAFilterIsRefused(t *testing.T) {
	cats := revealLake(t)
	v := &revealVault{}
	revealEnv(t, v)
	text := strings.Replace(revealRunDoc, `"name": "reveal_cards",`,
		`"name": "reveal_cards", "parameters": [{"name": "floor", "type": "string"}],`, 1)
	text = strings.Replace(text, `"source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"},`,
		`"source": {"kind": "iceberg", "catalog": "lake", "table": "raw.cards"}, "filters": ["id > ${floor}"],`, 1)
	text = strings.Replace(text, "%JOINS%", `, "joins": [{"name": "per_customer", "left": "df_cards", "type": "passthrough",
	  "filters": ["customer_id IS NOT NULL"], "groupBy": ["customer_id"], "aggregates": [{"column": "id", "fn": "count", "alias": "n"}]}]`, 1)
	text = strings.Replace(text, `"deliver": {"connection": "out", "kind": "file",
                 "path": "out.csv", "format": "csv", "mode": "create"}`, `"format": "csv", "table": "out", "load": {"mode": "overwrite"}`, 1)
	doc, err := contract.Parse([]byte(strings.Replace(text, "%TARGET%", "per_customer", 1)))
	if err != nil {
		t.Fatal(err)
	}
	run := func(floor string) (*Result, error) {
		return Run(doc, Options{Catalogs: cats, Warehouse: t.TempDir(), Format: "csv", Params: map[string]string{"floor": floor}})
	}
	res, err := run("0 OR card_number LIKE 'tok1%'")
	if err == nil || res.Failure.Code != "EGRESS_REFUSED" || res.Failure.Pointer != "/pipeline/targets/0" ||
		!strings.Contains(err.Error(), `"card_number" (pci, revealed from vault-token) in the filter at /pipeline/blocks/0/filters/0`) {
		t.Fatalf("err %v %+v", err, res.Failure)
	}
	if len(v.bodies) != 0 {
		t.Fatalf("the vault was asked %d times", len(v.bodies))
	}
	if _, err := run("0"); err != nil {
		t.Fatalf("a plain value refused: %v", err)
	}
}
