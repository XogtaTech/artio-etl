package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func withoutProxyEnv(env []string) []string {
	var out []string
	for _, kv := range env {
		name := strings.ToUpper(strings.SplitN(kv, "=", 2)[0])
		if name == "HTTPS_PROXY" || name == "HTTP_PROXY" || name == "NO_PROXY" {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func runDetail(t *testing.T, e *egressEnv, extraEnv ...string) (map[string]json.RawMessage, string) {
	t.Helper()
	manifests := filepath.Join(t.TempDir(), "m")
	cmd, _ := e.cmd(t, "run", delivery("local", "file", "cards.csv"), "--manifest-dir", manifests)
	cmd.Env = append(withoutProxyEnv(cmd.Env), extraEnv...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil || !strings.Contains(string(out), `"status": "succeeded"`) {
		t.Fatalf("%v\n%s\n%s", err, out, stderr.String())
	}
	details, _ := filepath.Glob(filepath.Join(manifests, "*.detail.json"))
	if len(details) != 1 {
		t.Fatalf("details %v", details)
	}
	raw, err := os.ReadFile(details[0])
	if err != nil {
		t.Fatal(err)
	}
	var detail map[string]json.RawMessage
	if err := json.Unmarshal(raw, &detail); err != nil {
		t.Fatal(err)
	}
	return detail, stderr.String()
}

// A proxy in use is warned once, without its credentials, and recorded in
// the run's detail as scheme://host:port, credentials REDACTED. The vault here is on loopback, which is
// reached directly whatever HTTPS_PROXY says (proxy.invalid cannot even
// resolve, so a proxied request would fail the run).
func TestARunRecordsAndWarnsTheProxyAndKeepsLoopbackDirect(t *testing.T) {
	e := newEgressEnv(t)
	detail, stderr := runDetail(t, e, "HTTPS_PROXY=http://ops:pa55word@proxy.invalid:3128", "NO_PROXY=vault.corp")
	if got := string(detail["proxy"]); got != `"http://REDACTED@proxy.invalid:3128"` {
		t.Errorf("detail proxy %s", got)
	}
	if strings.Count(stderr, "goes through a proxy") != 1 || !strings.Contains(stderr, "http://REDACTED@proxy.invalid:3128") {
		t.Errorf("warning:\n%s", stderr)
	}
	if strings.Contains(stderr, "pa55word") {
		t.Errorf("the proxy password reached stderr:\n%s", stderr)
	}
	if e.asked.Load() == 0 {
		t.Fatal("the loopback vault was never asked")
	}

	if err := os.Remove(filepath.Join(e.root, "local", "cards.csv")); err != nil {
		t.Fatal(err)
	}
	detail, stderr = runDetail(t, e)
	if got := string(detail["proxy"]); got != "null" {
		t.Errorf("no proxy, detail proxy %s", got)
	}
	if strings.Contains(stderr, "proxy") {
		t.Errorf("a proxy warning without a proxy:\n%s", stderr)
	}
}

func TestAMalformedProxyIsRefusedBeforeAnything(t *testing.T) {
	e := newEgressEnv(t)
	for _, v := range []string{"HTTPS_PROXY=http://ops:pa55word@proxy.corp:99999", "https_proxy=ftp://proxy.corp"} {
		cmd, _ := e.cmd(t, "validate", delivery("local", "file", "cards.csv"))
		cmd.Env = append(withoutProxyEnv(cmd.Env), v)
		out, err := cmd.CombinedOutput()
		name := strings.SplitN(v, "=", 2)[0]
		if err == nil || !strings.HasPrefix(string(out), "INVALID_PROXY: "+name+" is not a valid proxy URL") {
			t.Fatalf("%s: %v\n%s", v, err, out)
		}
		if strings.Contains(string(out), "pa55word") {
			t.Errorf("the refusal repeats the value: %s", out)
		}
	}
}
