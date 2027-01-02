package reveal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeVault struct {
	mu       sync.Mutex
	requests []wireRequest
	auths    []string
	// status, when set, answers every request with it.
	status func(n int) (int, string)
	calls  atomic.Int32
}

func (f *fakeVault) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n := int(f.calls.Add(1))
	var req wireRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	f.mu.Lock()
	f.requests = append(f.requests, req)
	f.auths = append(f.auths, r.Header.Get("Authorization"))
	f.mu.Unlock()
	if f.status != nil {
		if code, reason := f.status(n); code != 0 {
			w.Header().Set("Content-Type", "application/json")
			if code == http.StatusServiceUnavailable {
				w.Header().Set("Retry-After", "0")
			}
			w.WriteHeader(code)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": "no", "reason": reason})
			return
		}
	}
	var out []string
	switch r.URL.Path {
	case DetokenizePath:
		for _, t := range req.Tokens {
			out = append(out, "PAN-"+t)
		}
	case DecryptPath:
		for i, v := range req.Values {
			out = append(out, "clear-"+v+"@"+req.Subjects[i])
		}
	default:
		http.NotFound(w, r)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"values": out})
}

func newClient(t *testing.T, h http.Handler, batch int) (*Client, string) {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	tok := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tok, []byte("tok-one\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := New(Config{CustodyURI: srv.URL, KeyringURI: srv.URL, TokenFile: tok, Batch: batch, AllowLoopbackHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	c.backoff = time.Millisecond
	return c, tok
}

var req = Request{Purpose: "chargeback", Column: "raw.card_txn.card_number", Class: "pci", QueryID: "run-1"}

func TestDetokenizeIsPositionalAndSendsEachTokenOnce(t *testing.T) {
	f := &fakeVault{}
	c, _ := newClient(t, f, 2)
	got, err := c.Detokenize(context.Background(), req, []string{"a", "b", "a", "c", "b"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "PAN-a,PAN-b,PAN-a,PAN-c,PAN-b" {
		t.Fatalf("got %v", got)
	}
	sent := 0
	for _, r := range f.requests {
		sent += len(r.Tokens)
		if len(r.Tokens) > 2 {
			t.Errorf("a batch of %d exceeds the configured 2", len(r.Tokens))
		}
		if r.Purpose != "chargeback" || r.Column != req.Column || r.Class != "pci" || r.QueryID != "run-1" {
			t.Errorf("request declared %+v", r)
		}
	}
	if sent != 3 {
		t.Errorf("sent %d tokens for 3 distinct", sent)
	}
	for _, a := range f.auths {
		if a != "Bearer tok-one" {
			t.Errorf("authorization %q", a)
		}
	}
}

func TestDecryptPairsSubjectsWithValues(t *testing.T) {
	f := &fakeVault{}
	c, _ := newClient(t, f, 10)
	got, err := c.Decrypt(context.Background(), req, []string{"c:1", "c:2", "c:1"}, []string{"x", "x", "x"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "clear-x@c:1,clear-x@c:2,clear-x@c:1" {
		t.Fatalf("got %v", got)
	}
	if n := len(f.requests[0].Values); n != 2 {
		t.Errorf("sent %d pairs for 2 distinct", n)
	}
}

func TestTheTokenFileIsReadForEveryRequest(t *testing.T) {
	f := &fakeVault{}
	c, tok := newClient(t, f, 10)
	if _, err := c.Detokenize(context.Background(), req, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tok, []byte("tok-two"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Detokenize(context.Background(), req, []string{"a"}); err != nil {
		t.Fatal(err)
	}
	if f.auths[1] != "Bearer tok-two" {
		t.Fatalf("the rotated token was not picked up: %q", f.auths[1])
	}
}

func TestA503IsRetriedAndThenAnswers(t *testing.T) {
	f := &fakeVault{status: func(n int) (int, string) {
		if n == 1 {
			return http.StatusServiceUnavailable, "overloaded"
		}
		return 0, ""
	}}
	c, _ := newClient(t, f, 10)
	got, err := c.Detokenize(context.Background(), req, []string{"a"})
	if err != nil || got[0] != "PAN-a" {
		t.Fatalf("got %v %v", got, err)
	}
	if f.calls.Load() != 2 {
		t.Errorf("%d calls, want 2", f.calls.Load())
	}
}

func TestA503ThatPersistsFailsAfterTheAttempts(t *testing.T) {
	f := &fakeVault{status: func(int) (int, string) { return http.StatusServiceUnavailable, "" }}
	c, _ := newClient(t, f, 10)
	_, err := c.Detokenize(context.Background(), req, []string{"a"})
	var re *Error
	if !errors.As(err, &re) || re.Code() != CodeFailed {
		t.Fatalf("err %v", err)
	}
	if f.calls.Load() != MaxAttempts {
		t.Errorf("%d calls, want %d", f.calls.Load(), MaxAttempts)
	}
}

func TestARefusalIsNotRetriedAndCarriesNoValue(t *testing.T) {
	for _, code := range []int{401, 403, 410, 422} {
		f := &fakeVault{status: func(int) (int, string) { return code, "purpose" }}
		c, _ := newClient(t, f, 10)
		_, err := c.Detokenize(context.Background(), req, []string{"4111111111111111"})
		var re *Error
		if !errors.As(err, &re) || re.Code() != CodeRefused {
			t.Fatalf("%d: %v", code, err)
		}
		if f.calls.Load() != 1 {
			t.Errorf("%d was retried: %d calls", code, f.calls.Load())
		}
		if msg := err.Error(); strings.Contains(msg, "4111") || !strings.Contains(msg, "reason purpose") ||
			!strings.Contains(msg, req.Column) {
			t.Errorf("%d: message %q", code, msg)
		}
	}
}

func TestAShortOrNullAnswerFailsClosed(t *testing.T) {
	for _, body := range []string{`{"values":["x"]}`, `{"values":["x",null]}`, `not json`} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(body)) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter.no-direct-write-to-responsewriter -- test code
		}))
		tok := filepath.Join(t.TempDir(), "t")
		_ = os.WriteFile(tok, []byte("t"), 0o600)
		c, _ := New(Config{CustodyURI: srv.URL, TokenFile: tok, AllowLoopbackHTTP: true})
		got, err := c.Detokenize(context.Background(), req, []string{"a", "b"})
		srv.Close()
		if err == nil {
			t.Errorf("%s: answered %v", body, got)
		}
	}
}

func TestAnUnreachableVaultFails(t *testing.T) {
	l, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := l.Addr().String()
	l.Close()
	tok := filepath.Join(t.TempDir(), "t")
	_ = os.WriteFile(tok, []byte("t"), 0o600)
	c, err := New(Config{CustodyURI: "http://" + addr, TokenFile: tok, AllowLoopbackHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	c.backoff = time.Millisecond
	_, err = c.Detokenize(context.Background(), req, []string{"a"})
	var re *Error
	if !errors.As(err, &re) || re.Code() != CodeFailed || !strings.Contains(err.Error(), "could not be reached") {
		t.Fatalf("err %v", err)
	}
}

func TestARedirectIsRefused(t *testing.T) {
	other := httptest.NewServer(&fakeVault{})
	defer other.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL+r.URL.Path, http.StatusTemporaryRedirect) // nosemgrep: go.lang.security.injection.open-redirect.open-redirect -- test code
	}))
	defer srv.Close()
	tok := filepath.Join(t.TempDir(), "t")
	_ = os.WriteFile(tok, []byte("t"), 0o600)
	c, _ := New(Config{CustodyURI: srv.URL, TokenFile: tok, AllowLoopbackHTTP: true})
	if _, err := c.Detokenize(context.Background(), req, []string{"a"}); err == nil || !strings.Contains(err.Error(), "redirect") {
		t.Fatalf("err %v", err)
	}
}

// A vault is reached over https. Plain http is refused to any host other
// than loopback whatever the environment says, and to loopback unless
// ARTIO_ALLOW_LOOPBACK_HTTP=1.
func TestPlaintextIsOnlyForLoopbackWithTheDevFlag(t *testing.T) {
	for _, c := range []struct {
		cfg  Config
		want string
	}{
		{Config{CustodyURI: "http://vault.example:8080"}, "https only"},
		{Config{CustodyURI: "http://vault.example:8080", AllowLoopbackHTTP: true}, "https only"},
		{Config{CustodyURI: "http://10.0.0.5:8080", AllowLoopbackHTTP: true}, "https only"},
		{Config{KeyringURI: "http://localhost:1"}, "ARTIO_ALLOW_LOOPBACK_HTTP=1"},
		{Config{KeyringURI: "http://127.0.0.1:1"}, "ARTIO_ALLOW_LOOPBACK_HTTP=1"},
		{Config{KeyringURI: "http://[::1]:1"}, "ARTIO_ALLOW_LOOPBACK_HTTP=1"},
		{Config{CustodyURI: "ftp://vault.example"}, "use https"},
		{Config{CustodyURI: "https://vault.example"}, ""},
		{Config{KeyringURI: "http://localhost:1", AllowLoopbackHTTP: true}, ""},
		{Config{KeyringURI: "http://127.0.0.2:1", AllowLoopbackHTTP: true}, ""},
		{Config{KeyringURI: "http://[::1]:1", AllowLoopbackHTTP: true}, ""},
	} {
		_, err := New(c.cfg)
		if c.want == "" {
			if err != nil {
				t.Errorf("%+v: %v", c.cfg, err)
			}
		} else if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%+v: %v, want %q", c.cfg, err, c.want)
		}
	}
}

func TestTheLoopbackFlagIsOneOrUnset(t *testing.T) {
	for v, want := range map[string]bool{"": false, "0": false, "1": true} {
		t.Setenv(EnvAllowLoopbackHTTP, v)
		c, err := ConfigFromEnv()
		if err != nil || c.AllowLoopbackHTTP != want {
			t.Errorf("%q: %v %v", v, c.AllowLoopbackHTTP, err)
		}
	}
	for _, v := range []string{"true", "yes", " 1"} {
		t.Setenv(EnvAllowLoopbackHTTP, v)
		if _, err := ConfigFromEnv(); err == nil {
			t.Errorf("%q accepted", v)
		}
	}
	t.Setenv("ARTIO_REVEAL_ALLOW_PLAINTEXT", "1")
	t.Setenv(EnvAllowLoopbackHTTP, "")
	c, _ := ConfigFromEnv()
	c.CustodyURI = "http://vault.example"
	if _, err := New(c); err == nil {
		t.Fatal("the retired ARTIO_REVEAL_ALLOW_PLAINTEXT still permits plaintext")
	}
}

func TestAMissingTokenFileFailsWithoutCallingTheVault(t *testing.T) {
	f := &fakeVault{}
	srv := httptest.NewServer(f)
	defer srv.Close()
	c, _ := New(Config{CustodyURI: srv.URL, TokenFile: filepath.Join(t.TempDir(), "absent"), AllowLoopbackHTTP: true})
	if _, err := c.Detokenize(context.Background(), req, []string{"a"}); err == nil {
		t.Fatal("no error")
	}
	if f.calls.Load() != 0 {
		t.Fatal("the vault was called without a token")
	}
}

func TestConfigFromEnv(t *testing.T) {
	t.Setenv(EnvCustodyURI, "https://custody.example")
	t.Setenv(EnvBatch, "100")
	t.Setenv(EnvConcurrency, "3")
	t.Setenv(EnvTimeout, "5s")
	c, err := ConfigFromEnv()
	if err != nil || c.Batch != 100 || c.Concurrency != 3 || c.Timeout != 5*time.Second || c.CustodyURI != "https://custody.example" {
		t.Fatalf("%+v %v", c, err)
	}
	t.Setenv(EnvBatch, "-1")
	if _, err := ConfigFromEnv(); err == nil {
		t.Fatal("a negative batch was accepted")
	}
}

// A batch has one number at each of its tries, and another than every other
// batch: that is how a vault knows that it was charged already.
func TestABatchKeepsItsNumber(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]map[string]int{} // the batch's first token -> its numbers
	f := &fakeVault{}
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(raw))
		var q wireRequest
		_ = json.Unmarshal(raw, &q)
		mu.Lock()
		first := seen[q.Tokens[0]] == nil
		if first {
			seen[q.Tokens[0]] = map[string]int{}
		}
		seen[q.Tokens[0]][r.Header.Get(BatchHeader)]++
		mu.Unlock()
		if first { // the vault did its work, and the answer is lost
			panic(http.ErrAbortHandler)
		}
		f.ServeHTTP(w, r)
	})
	c, _ := newClient(t, h, 2)
	if _, err := c.Detokenize(context.Background(), req, []string{"a", "b", "c", "d", "e", "f"}); err != nil {
		t.Fatal(err)
	}
	numbers := map[string]bool{}
	for batch, tries := range seen {
		if len(tries) != 1 {
			t.Errorf("batch %s went out under %d numbers", batch, len(tries))
		}
		for n, count := range tries {
			if n == "" || count != 2 || numbers[n] {
				t.Errorf("batch %s: number %q, %d tries, used before %v", batch, n, count, numbers[n])
			}
			numbers[n] = true
		}
	}
	if len(numbers) != 3 {
		t.Errorf("%d numbers for 3 batches", len(numbers))
	}
}
