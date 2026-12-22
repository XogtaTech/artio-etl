package observe

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/proxyenv"
	"github.com/xogtatech/artio-etl/internal/runner"
)

// The Pushgateway is the customer's observability infrastructure (ADR 0004):
// plain http to it is allowed, warned and recorded; what is Artio's own rule
// is how it talks to it. The same rules as artio-ingest's artio-obs Push.

func pushed(t *testing.T) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func TestPushRefusesCredentialsInTheURLAndNeverEchoesThem(t *testing.T) {
	srv, hits := pushed(t)
	gateway := strings.Replace(srv.URL, "http://", "http://ops:s3cret@", 1)
	err := Push(context.Background(), gateway, &runner.Result{Pipeline: "p"})
	if err == nil || !strings.Contains(err.Error(), "user info") || strings.Contains(err.Error(), "s3cret") {
		t.Fatalf("err %v", err)
	}
	if hits.Load() != 0 {
		t.Fatal("pushed with credentials in the URL")
	}
}

func TestPushRefusesASchemeOtherThanHTTP(t *testing.T) {
	for _, g := range []string{"ftp://gw.example:21/", "gw.example:9091", "file:///tmp/x"} {
		if err := Push(context.Background(), g, &runner.Result{Pipeline: "p"}); err == nil {
			t.Errorf("%s accepted", g)
		}
	}
}

func TestPushErrorsNameTheOriginOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	// TEST-NET-1: unroutable, so the push fails, and the error must not carry
	// the path or query of the configured address.
	err := Push(ctx, "http://192.0.2.1:9091/private-prefix?tenant=acme", &runner.Result{Pipeline: "p"})
	if err == nil || !strings.Contains(err.Error(), "http://192.0.2.1:9091") ||
		strings.Contains(err.Error(), "private-prefix") || strings.Contains(err.Error(), "acme") || strings.Contains(err.Error(), "/metrics/job") {
		t.Fatalf("err %v", err)
	}
}

func TestPlainHTTPToAnotherHostIsWarnedAndRecorded(t *testing.T) {
	var buf bytes.Buffer
	old := Stderr
	Stderr = &buf
	defer func() { Stderr = old }()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	res := &runner.Result{Pipeline: "p"}
	_ = Push(ctx, "http://192.0.2.2:9091/x", res)
	if !strings.Contains(buf.String(), "plain http to http://192.0.2.2:9091") || strings.Contains(buf.String(), "/x") {
		t.Fatalf("warning %q", buf.String())
	}
	if res.MetricsPush == nil || res.MetricsPush.Origin != "http://192.0.2.2:9091" || res.MetricsPush.Transport != "plaintext" {
		t.Fatalf("record %+v", res.MetricsPush)
	}
	// Loopback is not warned; it never leaves the host.
	buf.Reset()
	srv, _ := pushed(t)
	loop := &runner.Result{Pipeline: "p"}
	if err := Push(context.Background(), srv.URL, loop); err != nil || buf.Len() != 0 || loop.MetricsPush.Transport != "plaintext" {
		t.Fatalf("err %v warning %q record %+v", err, buf.String(), loop.MetricsPush)
	}
}

func TestACredentialIsNeverSentOverPlainHTTPToAnotherHost(t *testing.T) {
	if _, err := checkGateway("http://gw.example:9091", true); err == nil {
		t.Fatal("a credential over plain http to another host was allowed")
	}
	for _, g := range []string{"http://127.0.0.1:9091", "http://localhost:9091", "https://gw.example"} {
		if _, err := checkGateway(g, true); err != nil {
			t.Errorf("%s: %v", g, err)
		}
	}
}

func TestPushFollowsARedirectOnlyToTheSameOrigin(t *testing.T) {
	other, otherHits := pushed(t)
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect) // nosemgrep: go.lang.security.injection.open-redirect.open-redirect -- test server redirecting on purpose
	}))
	defer first.Close()
	err := Push(context.Background(), first.URL, &runner.Result{Pipeline: "p"})
	if err == nil || !strings.Contains(err.Error(), "same scheme, host and port") {
		t.Fatalf("err %v", err)
	}
	if otherHits.Load() != 0 {
		t.Fatal("the redirect was followed to another origin")
	}
	same := httptest.NewServer(nil)
	defer same.Close()
	same.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/moved/metrics/job/artio-etl/pipeline/p" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, r, "/moved"+r.URL.Path, http.StatusTemporaryRedirect) // nosemgrep: go.lang.security.injection.open-redirect.open-redirect -- test server redirecting on purpose
	})
	if err := Push(context.Background(), same.URL, &runner.Result{Pipeline: "p"}); err != nil {
		t.Fatalf("same-origin redirect: %v", err)
	}
}

func TestPushTimesOut(t *testing.T) {
	old := pushTimeout
	pushTimeout = 100 * time.Millisecond
	defer func() { pushTimeout = old }()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-release }))
	defer srv.Close()
	defer close(release)
	start := time.Now()
	if err := Push(context.Background(), srv.URL, &runner.Result{Pipeline: "p"}); err == nil {
		t.Fatal("a gateway that never answers did not time out")
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("the timeout was not applied")
	}
}

func TestPushGoesThroughTheSharedProxyRule(t *testing.T) {
	var host atomic.Value
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host.Store(r.URL.Host)
		w.WriteHeader(http.StatusOK)
	}))
	defer proxy.Close()
	s, err := proxyenv.FromEnv(func(k string) string {
		if k == "HTTP_PROXY" {
			return proxy.URL
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	defer proxyenv.SetProcess(s)()
	if err := Push(context.Background(), "http://gw.example:9091", &runner.Result{Pipeline: "p"}); err != nil {
		t.Fatal(err)
	}
	if got, _ := host.Load().(string); got != "gw.example:9091" {
		t.Fatalf("the proxy saw %q", got)
	}
}

// A pipeline name is the customer's text, and the Pushgateway reads its path
// as label/value pairs: a name with "/", "%" or a dot segment must stay one
// grouping value, never decode into further labels or climb the path. Such a
// value goes as the gateway's base64 form (<label>@base64/<url-safe base64>),
// as artio-ingest's artio-obs pushes.
func TestPushKeepsThePipelineNameOneGroupingValue(t *testing.T) {
	var got atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Store(r.URL.EscapedPath())
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	for name, want := range map[string]string{
		"daily":                "/metrics/job/artio-etl/pipeline/daily",
		"claims_v2.daily-load": "/metrics/job/artio-etl/pipeline/claims_v2.daily-load",
		"claims/daily":         "/metrics/job/artio-etl/pipeline@base64/Y2xhaW1zL2RhaWx5",
		"x/instance/evil":      "/metrics/job/artio-etl/pipeline@base64/eC9pbnN0YW5jZS9ldmls",
		"x%2Finstance%2Fevil":  "/metrics/job/artio-etl/pipeline@base64/eCUyRmluc3RhbmNlJTJGZXZpbA==",
		"..":                   "/metrics/job/artio-etl/pipeline@base64/Li4=",
		".":                    "/metrics/job/artio-etl/pipeline@base64/Lg==",
		"a b":                  "/metrics/job/artio-etl/pipeline@base64/YSBi",
		"été":                  "/metrics/job/artio-etl/pipeline@base64/w6l0w6k=",
	} {
		got.Store("")
		if err := Push(context.Background(), srv.URL, &runner.Result{Pipeline: name}); err != nil {
			t.Fatalf("%q: %v", name, err)
		}
		if p := got.Load().(string); p != want {
			t.Errorf("%q: path %s, want %s", name, p, want)
		}
	}
}
