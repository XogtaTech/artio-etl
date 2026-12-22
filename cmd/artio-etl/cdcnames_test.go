package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

// L1-1 for a cdc document: a merge key the block reads but does not keep
// (keep is false while another of its columns is kept) is never projected,
// so the merge has no such column. validate refuses it, naming the column,
// the target that names it and the block that drops it, with the message a
// batch node's filter gets; serve refuses it the same way before a catalog,
// a connection or a secret is resolved, so the secrets backend is never
// asked.
const cdcDroppedDoc = `{"version":"1.13","pipeline":{"name":"cdc_dropped","blocks":[{"name":"orders",
 "source":{"kind":"cdc","connection":"pg","driver":"postgres","table":"public.orders","publication":"pub","slot":"s"},
 "columns":[{"name":"id","type":"bigint","keep":true},{"name":"region","type":"string","keep":false}]}],"joins":[],
 "targets":[{"block":"orders","catalog":"lake","table":"db.orders","format":"iceberg",
  "load":{"mode":"cdc","keys":["region"],"operationColumn":"_cdc_op","sequenceColumn":"_cdc_seq",
   "operations":{"insert":["I"],"update":["U"],"delete":["D"]},"deleteMode":"hard"}}]}}`

func TestValidateAndServeRefuseACdcMergeKeyTheBlockDoesNotKeep(t *testing.T) {
	cli, root := buildCLI(t), t.TempDir()
	var asked atomic.Int64
	vault := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		http.Error(w, "no", http.StatusForbidden)
	}))
	t.Cleanup(vault.Close)
	write := func(name, body string) string {
		p := filepath.Join(root, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	doc := write("doc.json", cdcDroppedDoc)
	conns := write("connections.json", `{"connections":{"pg":{"driver":"postgres","urlRef":"vault:secret/data/pg#url"}}}`)
	cats := write("catalogs.json", `{"lake":{"kind":"hadoop","warehouse":"`+filepath.Join(root, "lake")+`","access":"readwrite",
	  "propertiesRef":{"credential":"vault:secret/data/lake#credential"}}}`)
	token := write("vault-token", "t")
	var env []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "ARTIO_") && !strings.HasPrefix(kv, "VAULT_") {
			env = append(env, kv)
		}
	}
	env = append(env, "VAULT_ADDR="+vault.URL, "VAULT_TOKEN_FILE="+token, "ARTIO_ALLOW_LOOPBACK_HTTP=1")
	const why = `COLUMN_NOT_FOUND: /pipeline/targets/0/load/keys/0: the target of orders names "region", which block "orders" reads but does not keep`
	for _, args := range [][]string{
		{"validate", "--file", doc, "--connections-file", conns, "--catalogs-file", cats},
		{"serve", doc, "--connections-file", conns, "--catalogs-file", cats},
		{"replay", doc, "--from", "postgres:0/1", "--connections-file", conns, "--catalogs-file", cats},
	} {
		c := exec.Command(cli, args...) // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code
		c.Dir, c.Env = root, env
		out, err := c.CombinedOutput()
		if err == nil || !strings.Contains(string(out), why) {
			t.Fatalf("%s: %v\n%s", args[0], err, out)
		}
	}
	if n := asked.Load(); n != 0 {
		t.Fatalf("the secrets backend was asked %d times", n)
	}
}
