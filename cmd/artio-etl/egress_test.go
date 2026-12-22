package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/sources"
)

// Egress, as an operator meets it: `artio-etl validate` and `artio-etl run`
// used directly, with no Artio Run in front, hold a document that reveals to
// the same rule. Every refusal comes before the vault is asked for anything.

const egressDoc = `{
  "version": "1.13",
  "pipeline": {
    "name": "egress_cli",
    "blocks": [{
      "name": "cards",
      "source": {"kind": "iceberg", "catalog": "src", "table": "raw.cards"},
      "columns": [
        {"name": "id", "type": "bigint", "keep": true},
        {"name": "card_number", "type": "string", "keep": true,
         "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}}
      ]
    }],
    "targets": [%TARGET%]
  }
}`

type egressEnv struct {
	cli, root, conns, cats string
	env                    []string
	asked                  *atomic.Int64
}

func newEgressEnv(t *testing.T) *egressEnv {
	t.Helper()
	e := &egressEnv{cli: buildCLI(t), root: t.TempDir(), asked: &atomic.Int64{}}
	for _, d := range []string{"local", "stated"} {
		if err := os.MkdirAll(filepath.Join(e.root, d), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	write := func(name, body string) string {
		p := filepath.Join(e.root, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	protectedLake(t, filepath.Join(e.root, "src"))
	conns := map[string]map[string]string{
		"db":          {"driver": "postgres", "url": "postgres://db.example/app"},
		"db_onsite":   {"driver": "postgres", "url": "postgres://db.example/app", "egress": "permitted"},
		"bus":         {"driver": "kafka", "url": "broker.example:9092"},
		"bus_onsite":  {"driver": "kafka", "url": "broker.example:9092", "egress": "permitted"},
		"drop":        {"driver": "sftp", "url": "sftp://files.example/drop"},
		"bucket":      {"driver": "file", "basePath": "s3://bucket/out"},
		"local":       {"driver": "file", "basePath": filepath.Join(e.root, "local")},
		"stated":      {"driver": "file", "basePath": "stated", "egress": "permitted"},
		"local_guard": {"driver": "file", "basePath": filepath.Join(e.root, "local"), "egress": "protected"},
	}
	raw, _ := json.Marshal(map[string]any{"connections": conns})
	e.conns = write("connections.json", string(raw))
	cats, _ := json.Marshal(map[string]any{
		"src":    map[string]string{"kind": "hadoop", "warehouse": filepath.Join(e.root, "src")},
		"lake":   map[string]string{"kind": "hadoop", "warehouse": filepath.Join(e.root, "lake"), "access": "readwrite"},
		"onsite": map[string]string{"kind": "hadoop", "warehouse": filepath.Join(e.root, "onsite"), "access": "readwrite", "egress": "permitted"},
	})
	e.cats = write("catalogs.json", string(cats))
	vault := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		e.asked.Add(1)
		var body struct {
			Tokens []string `json:"tokens"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		out := make([]string, len(body.Tokens))
		for i, tok := range body.Tokens {
			out[i] = "PAN-" + tok
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"values": out})
	}))
	t.Cleanup(vault.Close)
	tok := write("token", "workload-token")
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "ARTIO_") {
			e.env = append(e.env, kv)
		}
	}
	e.env = append(e.env, "ARTIO_VAULT_URI="+vault.URL, "ARTIO_REVEAL_TOKEN_FILE="+tok,
		"ARTIO_ALLOW_LOOPBACK_HTTP=1") // the fake vault is http on 127.0.0.1
	return e
}

// protectedLake holds raw.cards as an extract lands it: card_number is a
// vault token.
func protectedLake(t *testing.T, warehouse string) {
	t.Helper()
	ctx := context.Background()
	cats := sources.Catalogs{"src": {Kind: "hadoop", Warehouse: warehouse, Access: "readwrite"}}
	cat, _, err := cats.OpenForWrite(ctx, "src")
	if err != nil {
		t.Fatal(err)
	}
	if err := cat.CreateNamespace(ctx, icetable.Identifier{"raw"}, nil); err != nil {
		t.Fatal(err)
	}
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64},
		iceberg.NestedField{ID: 2, Name: "card_number", Type: iceberg.PrimitiveTypes.String},
	)
	as := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "card_number", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, as)
	b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2}, nil)
	b.Field(1).(*array.StringBuilder).AppendValues([]string{"tokA", "tokB"}, nil)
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
}

func (e *egressEnv) cmd(t *testing.T, verb, target string, extra ...string) (*exec.Cmd, string) {
	t.Helper()
	doc := filepath.Join(t.TempDir(), "doc.json")
	if err := os.WriteFile(doc, []byte(strings.Replace(egressDoc, "%TARGET%", target, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{verb, "--file", doc, "--connections-file", e.conns, "--catalogs-file", e.cats}
	if verb == "run" {
		args = append(args, "--warehouse", filepath.Join(t.TempDir(), "landed"))
	}
	c := exec.Command(e.cli, append(args, extra...)...) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
	c.Dir = e.root
	c.Env = append([]string{}, e.env...)
	return c, doc
}

func delivery(conn, kind, dest string) string {
	switch kind {
	case "database":
		return `{"block": "cards", "deliver": {"connection": "` + conn + `", "kind": "database", "table": "` + dest + `", "mode": "append"}}`
	case "kafka":
		return `{"block": "cards", "deliver": {"connection": "` + conn + `", "kind": "kafka", "topic": "` + dest + `"}}`
	}
	return `{"block": "cards", "deliver": {"connection": "` + conn + `", "kind": "file", "path": "` + dest + `", "format": "csv", "mode": "create"}}`
}

const lakeTable = `{"block": "cards", "format": "iceberg", "catalog": "%s", "table": "gold.cards", "load": {"mode": "overwrite"}}`

type egressCase struct {
	name, target string
	env          string
	extra        []string
	// why is what the refusal says about the destination.
	why string
}

var refusedCases = []egressCase{
	{name: "database, unstated", target: delivery("db", "database", "app.cards"),
		why: `database table app.cards on connection db is protected (from the default, as connections entry "db" does not state it is on premises)`},
	{name: "kafka, unstated", target: delivery("bus", "kafka", "cards"),
		why: `kafka topic cards on connection bus is protected (from the default, as connections entry "bus" does not state it is on premises)`},
	{name: "sftp, unstated", target: delivery("drop", "file", "cards.csv"),
		why: `file cards.csv on connection drop is protected (from the default, as connections entry "drop" does not state it is on premises)`},
	{name: "s3, unstated", target: delivery("bucket", "file", "cards.csv"),
		why: `file cards.csv on connection bucket is protected (from the default, as "s3://bucket/out" is not a local directory)`},
	{name: "iceberg lake table, unstated", target: strings.Replace(lakeTable, "%s", "lake", 1),
		why: `iceberg table gold.cards in catalog lake is protected (from the default, as catalogs entry "lake" does not state it is on premises)`},
	{name: "landed table", target: `{"block": "cards", "format": "csv", "table": "out.cards", "load": {"mode": "overwrite"}}`,
		why: `landed table out.cards under --warehouse is protected`},
	{name: "local directory, stated protected", target: delivery("local_guard", "file", "cards.csv"),
		why: `file cards.csv on connection local_guard is protected (from connections entry "local_guard")`},
	{name: "--egress protected over a permitted connection", target: delivery("db_onsite", "database", "app.cards"),
		extra: []string{"--egress", "protected"},
		why:   `database table app.cards on connection db_onsite is protected (from the run's --egress)`},
	{name: "--egress protected over a local directory", target: delivery("local", "file", "cards.csv"),
		extra: []string{"--egress", "protected"},
		why:   `file cards.csv on connection local is protected (from the run's --egress)`},
	{name: "ARTIO_EGRESS=protected over a permitted catalog", target: strings.Replace(lakeTable, "%s", "onsite", 1),
		env: "ARTIO_EGRESS=protected",
		why: `iceberg table gold.cards in catalog onsite is protected (from the run's --egress)`},
}

const refusedColumn = `clear values go only to a destination on premises, and this one would receive "card_number" (pci, revealed from vault-token)`

func TestValidateRefusesRevealedColumnsBoundForAProtectedDestination(t *testing.T) {
	e := newEgressEnv(t)
	for _, c := range refusedCases {
		t.Run(c.name, func(t *testing.T) {
			cmd, _ := e.cmd(t, "validate", c.target, c.extra...)
			if c.env != "" {
				cmd.Env = append(cmd.Env, c.env)
			}
			out, err := cmd.CombinedOutput()
			if err == nil {
				t.Fatalf("validate passed:\n%s", out)
			}
			if !strings.Contains(string(out), "EGRESS_REFUSED: /pipeline/targets/0: egress in reverse: "+c.why) ||
				!strings.Contains(string(out), refusedColumn) {
				t.Fatalf("output:\n%s\nwant %s", out, c.why)
			}
		})
	}
	if n := e.asked.Load(); n != 0 {
		t.Fatalf("the vault was asked %d times", n)
	}
}

func TestRunRefusesRevealedColumnsBoundForAProtectedDestinationBeforeTheVault(t *testing.T) {
	e := newEgressEnv(t)
	for _, c := range refusedCases {
		t.Run(c.name, func(t *testing.T) {
			cmd, _ := e.cmd(t, "run", c.target, c.extra...)
			if c.env != "" {
				cmd.Env = append(cmd.Env, c.env)
			}
			out, err := cmd.Output()
			if err == nil {
				t.Fatalf("run passed:\n%s", out)
			}
			var res struct {
				Status string `json:"status"`
				Error  struct {
					Code, Pointer, Message string
				} `json:"error"`
			}
			if jerr := json.Unmarshal(out, &res); jerr != nil {
				t.Fatalf("result is not JSON: %v\n%s", jerr, out)
			}
			if res.Status != "failed" || res.Error.Code != "EGRESS_REFUSED" || res.Error.Pointer != "/pipeline/targets/0" ||
				!strings.HasPrefix(res.Error.Message, "egress in reverse: "+c.why) || !strings.Contains(res.Error.Message, refusedColumn) {
				t.Fatalf("result %+v\nwant %s", res, c.why)
			}
		})
	}
	if n := e.asked.Load(); n != 0 {
		t.Fatalf("the vault was asked %d times", n)
	}
	if entries, _ := os.ReadDir(filepath.Join(e.root, "local")); len(entries) != 0 {
		t.Fatalf("the local directory holds %d files", len(entries))
	}
}

// Stated permitted, or a local directory, passes validate, including a
// database and a Kafka cluster a connections entry states are on premises.
func TestValidateAllowsPermittedDestinations(t *testing.T) {
	e := newEgressEnv(t)
	for _, c := range []struct{ target, says string }{
		{delivery("db_onsite", "database", "app.cards"), `database table app.cards on connection db_onsite: permitted (connections entry "db_onsite")`},
		{delivery("bus_onsite", "kafka", "cards"), `kafka topic cards on connection bus_onsite: permitted (connections entry "bus_onsite")`},
		{delivery("local", "file", "cards.csv"), `file cards.csv on connection local: permitted (the default, as the destination is a directory on the run host)`},
		{delivery("stated", "file", "cards.csv"), `file cards.csv on connection stated: permitted (connections entry "stated")`},
		{strings.Replace(lakeTable, "%s", "onsite", 1), `iceberg table gold.cards in catalog onsite: permitted (catalogs entry "onsite")`},
	} {
		cmd, _ := e.cmd(t, "validate", c.target, "--egress", "permitted")
		out, err := cmd.CombinedOutput()
		if err != nil || !strings.Contains(string(out), "egress_cli is valid") || !strings.Contains(string(out), "egress: "+c.says) {
			t.Fatalf("%v\n%s\nwant %s", err, out, c.says)
		}
	}
}

// A local directory, a connection stated permitted and a catalog stated
// permitted receive the clear values.
func TestRunDeliversToPermittedDestinations(t *testing.T) {
	e := newEgressEnv(t)
	for _, c := range []struct{ target, file string }{
		{delivery("local", "file", "cards.csv"), filepath.Join(e.root, "local", "cards.csv")},
		{delivery("stated", "file", "cards.csv"), filepath.Join(e.root, "stated", "cards.csv")},
		{strings.Replace(lakeTable, "%s", "onsite", 1), ""},
	} {
		cmd, _ := e.cmd(t, "run", c.target)
		out, err := cmd.Output()
		if err != nil || !strings.Contains(string(out), `"status": "succeeded"`) {
			t.Fatalf("%v\n%s", err, out)
		}
		if c.file != "" {
			b, err := os.ReadFile(c.file)
			if err != nil || !strings.Contains(string(b), "PAN-tokA") {
				t.Fatalf("%v %q", err, b)
			}
		}
	}
	if e.asked.Load() == 0 {
		t.Fatal("the vault was never asked")
	}
}

// B-02: a destination that receives no revealed column, but whose rows a
// revealed column decided (here a filter on the clear card number, then a
// grouping that drops it), learns the clear value from which rows arrive.
// validate and run both refuse it for a protected destination, naming the
// column and the position, before the vault is asked; a permitted one
// passes validate.
const decidedDoc = `{
  "version": "1.13",
  "pipeline": {
    "name": "egress_oracle",
    "blocks": [{
      "name": "cards",
      "source": {"kind": "iceberg", "catalog": "src", "table": "raw.cards"},
      "columns": [
        {"name": "id", "type": "bigint", "keep": true},
        {"name": "card_number", "type": "string", "keep": true,
         "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}}
      ]
    }],
    "joins": [{"name": "visa", "left": "cards", "type": "passthrough", "filters": ["card_number LIKE 'PAN-4%'"],
               "groupBy": ["id"], "aggregates": [{"column": "id", "fn": "count", "alias": "n"}]}],
    "targets": [{"block": "visa", "format": "iceberg", "catalog": "%s", "table": "gold.visa", "load": {"mode": "overwrite"}}]
  }
}`

func TestValidateAndRunRefuseARevealedColumnThatDecidesRowsForAProtectedDestination(t *testing.T) {
	e := newEgressEnv(t)
	cmd := func(verb, catalog string) *exec.Cmd {
		doc := filepath.Join(t.TempDir(), "doc.json")
		if err := os.WriteFile(doc, []byte(strings.Replace(decidedDoc, "%s", catalog, 1)), 0o600); err != nil {
			t.Fatal(err)
		}
		args := []string{verb, "--file", doc, "--connections-file", e.conns, "--catalogs-file", e.cats}
		if verb == "run" {
			args = append(args, "--warehouse", filepath.Join(t.TempDir(), "landed"))
		}
		c := exec.Command(e.cli, args...) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		c.Dir = e.root
		c.Env = append([]string{}, e.env...)
		return c
	}
	const why = `iceberg table gold.visa in catalog lake is protected`
	const decided = `"card_number" (pci, revealed from vault-token) in the filter at /pipeline/joins/0/filters/0`
	out, err := cmd("validate", "lake").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "EGRESS_REFUSED: /pipeline/targets/0: egress in reverse: "+why) ||
		!strings.Contains(string(out), decided) {
		t.Fatalf("validate: %v\n%s", err, out)
	}
	out, err = cmd("run", "lake").Output()
	var res struct {
		Status string                                  `json:"status"`
		Error  struct{ Code, Pointer, Message string } `json:"error"`
	}
	if jerr := json.Unmarshal(out, &res); err == nil || jerr != nil {
		t.Fatalf("run: %v %v\n%s", err, jerr, out)
	}
	if res.Status != "failed" || res.Error.Code != "EGRESS_REFUSED" || res.Error.Pointer != "/pipeline/targets/0" ||
		!strings.Contains(res.Error.Message, why) || !strings.Contains(res.Error.Message, decided) {
		t.Fatalf("run result %+v", res)
	}
	if n := e.asked.Load(); n != 0 {
		t.Fatalf("the vault was asked %d times", n)
	}
	if out, err := cmd("validate", "onsite").CombinedOutput(); err != nil {
		t.Fatalf("permitted destination refused: %v\n%s", err, out)
	}
}

// L1-1: a revealed column the block reads but does not keep (keep is false
// while another column is kept) never leaves the block, so a join downstream
// that names it has no such column. validate says so, naming the column and
// where it is named, and run refuses it the same way before the vault is
// asked: the document is wrong whatever the destination, and nothing about
// the clear value is learnt from it.
const droppedDoc = `{
  "version": "1.13",
  "pipeline": {
    "name": "egress_dropped",
    "blocks": [{
      "name": "cards",
      "source": {"kind": "iceberg", "catalog": "src", "table": "raw.cards"},
      "columns": [
        {"name": "id", "type": "bigint", "keep": true},
        {"name": "card_number", "type": "string", "keep": false,
         "reveal": {"protection": "vault-token", "purpose": "chargeback", "class": "pci"}}
      ]
    }],
    "joins": [{"name": "visa", "left": "cards", "type": "passthrough", "filters": ["card_number LIKE 'PAN-4%'"]}],
    "targets": [{"block": "visa", "format": "iceberg", "catalog": "%s", "table": "gold.visa", "load": {"mode": "overwrite"}}]
  }
}`

func TestValidateAndRunRefuseADownstreamNameForARevealedColumnTheBlockDoesNotKeep(t *testing.T) {
	e := newEgressEnv(t)
	cmd := func(verb, catalog string) *exec.Cmd {
		doc := filepath.Join(t.TempDir(), "doc.json")
		if err := os.WriteFile(doc, []byte(strings.Replace(droppedDoc, "%s", catalog, 1)), 0o600); err != nil {
			t.Fatal(err)
		}
		args := []string{verb, "--file", doc, "--connections-file", e.conns, "--catalogs-file", e.cats}
		if verb == "run" {
			args = append(args, "--warehouse", filepath.Join(t.TempDir(), "landed"))
		}
		c := exec.Command(e.cli, args...) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		c.Dir = e.root
		c.Env = append([]string{}, e.env...)
		return c
	}
	const why = `COLUMN_NOT_FOUND: /pipeline/joins/0/filters/0: visa names "card_number", which block "cards" reads but does not keep`
	for _, catalog := range []string{"lake", "onsite"} {
		out, err := cmd("validate", catalog).CombinedOutput()
		if err == nil || !strings.Contains(string(out), why) {
			t.Fatalf("validate (%s): %v\n%s", catalog, err, out)
		}
		out, err = cmd("run", catalog).Output()
		var res struct {
			Status string                                  `json:"status"`
			Error  struct{ Code, Pointer, Message string } `json:"error"`
		}
		if jerr := json.Unmarshal(out, &res); err == nil || jerr != nil {
			t.Fatalf("run (%s): %v %v\n%s", catalog, err, jerr, out)
		}
		// The run's failure is validate's refusal: its code, its pointer,
		// its message.
		if res.Status != "failed" || res.Error.Code != "COLUMN_NOT_FOUND" || res.Error.Pointer != "/pipeline/joins/0/filters/0" ||
			!strings.Contains(res.Error.Message, why) {
			t.Fatalf("run result (%s) %+v", catalog, res)
		}
	}
	if n := e.asked.Load(); n != 0 {
		t.Fatalf("the vault was asked %d times", n)
	}
}
