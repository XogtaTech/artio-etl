// Package reveal reads protected values back to clear through the vault that
// protected them: Artio Custody detokenises a vault token, Artio Keyring opens
// a value sealed under its subject's key. It is the engine's half of ADR 0004
// in artio-ingest, "the reverse path".
//
// The engine never decides who may see a clear value. It presents the run's
// workload identity token, names the purpose, the column and the class, and
// the vault checks them against a grant it holds and audits the request. This
// package holds no key and no vault credential: the token is read from the
// file ARTIO_REVEAL_TOKEN_FILE names, again for every request, so a token that
// is rotated in place is picked up.
//
// It fails closed. A refusal, an unreachable vault, a short answer or an
// erased subject is an error that fails the run; a protected value is never
// passed through as if it were clear and never replaced by a null.
package reveal

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-etl/internal/proxyenv"
	"github.com/xogtatech/artio-etl/internal/tlsmin"
)

// The environment a revealing run reads. The vault addresses are the ones
// the extract uses for the protect direction.
const (
	EnvCustodyURI  = "ARTIO_VAULT_URI"
	EnvKeyringURI  = "ARTIO_KEYRING_URI"
	EnvTokenFile   = "ARTIO_REVEAL_TOKEN_FILE" // #nosec G101 -- an environment variable, capability or path name, not a credential
	EnvCAFile      = "ARTIO_REVEAL_CA_FILE"
	EnvClientCert  = "ARTIO_REVEAL_CLIENT_CERT"
	EnvClientKey   = "ARTIO_REVEAL_CLIENT_KEY"
	EnvBatch       = "ARTIO_REVEAL_BATCH"
	EnvConcurrency = "ARTIO_REVEAL_CONCURRENCY"
	EnvTimeout     = "ARTIO_REVEAL_TIMEOUT"
	// EnvAllowLoopbackHTTP set to 1 permits http:// to a loopback address
	// (127.0.0.0/8, ::1, localhost), for a development or test vault on
	// the same host. Nothing permits http:// to any other host.
	EnvAllowLoopbackHTTP = "ARTIO_ALLOW_LOOPBACK_HTTP"
)

// The vault routes.
const (
	DetokenizePath = "/v1/reveal/detokenize" // #nosec G101 -- an environment variable, capability or path name, not a credential
	DecryptPath    = "/v1/reveal/decrypt"
)

// Defaults. Eight requests in flight across the run: measured on the
// installed estate (artio-ingest docs/measurements/2026-12-19-reveal), two
// left both vaults idle between answers and revealed 151k rows/s where eight
// revealed 273k, and past eight the rate stayed flat while the vaults' answer
// times grew. The vaults, not the engine, are then the limit.
const (
	DefaultBatch       = 4096
	DefaultConcurrency = 8
	DefaultTimeout     = 60 * time.Second
	// MaxElapsed bounds one batch: every attempt and every wait between them.
	MaxElapsed = 90 * time.Second
	// BatchHeader carries the number of a batch.
	BatchHeader = "X-Reveal-Batch"
	// MaxAttempts is how many times a retryable failure is tried.
	MaxAttempts = 4
	// maxResponse bounds a response body: a batch of values, not a stream.
	maxResponse = 64 << 20
)

// The failure codes a run ends with when a reveal fails.
const (
	// CodeRefused: the vault said no (401, 403, 410, 422). Asking again will
	// get the same answer; the grant, the token or the data must change.
	CodeRefused = "REVEAL_REFUSED"
	// CodeFailed: the vault could not be reached or answered wrongly.
	CodeFailed = "REVEAL_FAILED"
)

// Error is a reveal that did not happen. Its text names the column, the HTTP
// status and the vault's reason code, and never a token, subject or value.
type Error struct {
	Column string
	Status int    // zero when no answer came back
	Reason string // the vault's reason code, when it gave one
	// RequestID is the vault's X-Request-Id for the answer, when it gave
	// one: the key to the vault's audit line for the refused request.
	RequestID string
	msg       string
	// permanent marks a failure the same run would meet again: the data or
	// the configuration has to change, not the vault's availability.
	permanent bool
}

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString("reveal")
	if e.Column != "" {
		fmt.Fprintf(&b, " of %s", e.Column)
	}
	b.WriteString(": ")
	b.WriteString(e.msg)
	if e.Status != 0 {
		fmt.Fprintf(&b, " (HTTP %d", e.Status)
		if e.Reason != "" {
			fmt.Fprintf(&b, ", reason %s", e.Reason)
		}
		if e.RequestID != "" {
			fmt.Fprintf(&b, ", request id %s", e.RequestID)
		}
		b.WriteString(")")
	}
	return b.String()
}

// Code is the run's failure code for this error.
func (e *Error) Code() string {
	switch e.Status {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusGone, http.StatusUnprocessableEntity:
		return CodeRefused
	}
	return CodeFailed
}

// Retryable reports whether a later run might succeed unchanged.
func (e *Error) Retryable() bool { return e.Code() == CodeFailed && !e.permanent }

// Config is where the vaults are and how to reach them.
type Config struct {
	CustodyURI  string
	KeyringURI  string
	TokenFile   string
	Batch       int
	Concurrency int
	Timeout     time.Duration
	// TLS is used for https vaults; nil is the system roots at the estate's
	// TLS floor.
	TLS *tls.Config
	// AllowLoopbackHTTP permits http:// to a loopback address
	// ($ARTIO_ALLOW_LOOPBACK_HTTP=1). Without it every vault is https.
	AllowLoopbackHTTP bool
	// Proxy chooses the proxy for each request, as http.Transport.Proxy
	// does; nil is proxyenv.Proxy, the process's HTTPS_PROXY/NO_PROXY with
	// loopback, link-local and metadata addresses always direct. TLS is end
	// to end with the vault either way.
	Proxy func(*http.Request) (*url.URL, error)
}

// ConfigFromEnv reads the configuration from the environment.
func ConfigFromEnv() (Config, error) {
	c := Config{
		CustodyURI: strings.TrimSpace(os.Getenv(EnvCustodyURI)),
		KeyringURI: strings.TrimSpace(os.Getenv(EnvKeyringURI)),
		TokenFile:  strings.TrimSpace(os.Getenv(EnvTokenFile)),
	}
	var err error
	switch v := os.Getenv(EnvAllowLoopbackHTTP); v {
	case "", "0":
	case "1":
		c.AllowLoopbackHTTP = true
	default:
		return c, fmt.Errorf("%s is %q; it is 1 or unset", EnvAllowLoopbackHTTP, v)
	}
	if c.Batch, err = envInt(EnvBatch); err != nil {
		return c, err
	}
	if c.Concurrency, err = envInt(EnvConcurrency); err != nil {
		return c, err
	}
	if v := strings.TrimSpace(os.Getenv(EnvTimeout)); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return c, fmt.Errorf("%s=%q is not a positive duration", EnvTimeout, v)
		}
		c.Timeout = d
	}
	ca, cert, key := os.Getenv(EnvCAFile), os.Getenv(EnvClientCert), os.Getenv(EnvClientKey)
	if ca != "" || cert != "" || key != "" {
		t := &tls.Config{MinVersion: tlsmin.Version()}
		if ca != "" {
			pem, err := os.ReadFile(ca) // #nosec G304 G703 -- the CA bundle path from ARTIO_REVEAL_CA_FILE, set by the operator; only read
			if err != nil {
				return c, fmt.Errorf("%s: %w", EnvCAFile, err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(pem) {
				return c, fmt.Errorf("%s holds no PEM certificate", EnvCAFile)
			}
			t.RootCAs = pool
		}
		if (cert == "") != (key == "") {
			return c, fmt.Errorf("%s and %s go together", EnvClientCert, EnvClientKey)
		}
		if cert != "" {
			pair, err := tls.LoadX509KeyPair(cert, key)
			if err != nil {
				return c, fmt.Errorf("client certificate: %w", err)
			}
			t.Certificates = []tls.Certificate{pair}
		}
		c.TLS = t
	}
	return c, nil
}

func envInt(name string) (int, error) {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%s=%q is not a positive integer", name, v)
	}
	return n, nil
}

// Client calls the two vaults' reveal routes.
type Client struct {
	cfg  Config
	http *http.Client
	// sem bounds the requests in flight across the client, not per call: a
	// run reveals several columns over many batches, and the vault sees the
	// sum.
	sem chan struct{}
	// backoff is the first wait between attempts; tests shorten it.
	backoff time.Duration

	mu    sync.Mutex
	stats map[string]*Count
	// ledger keeps each revealed column's vault request ids, for the join
	// to the vault's audit lines.
	ledger ledger
}

// Count is what one revealed column cost: the run's side of the vault's
// audit. Cells is how many values the column held and were revealed; Sent is
// how many of them went to the vault after each call's deduplication, which
// is what the vault's audit lines sum to in "requested"; Requests is how many
// requests carried them, one allowed audit line each.
type Count struct {
	Column   string `json:"column"`
	Vault    string `json:"vault"`
	Cells    int64  `json:"cells"`
	Sent     int64  `json:"sent"`
	Requests int64  `json:"requests"`
}

// depth is how many batches a stream reveals at once: enough that the
// client's requests in flight stay full while the source decodes the next
// batch and the target writes the last.
func (c *Client) depth() int { return max(2, c.cfg.Concurrency) }

// Stats is the run's reveal counts, by column, in column order.
func (c *Client) Stats() []Count {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Count, 0, len(c.stats))
	for _, s := range c.stats {
		out = append(out, *s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Column < out[j].Column })
	return out
}

func (c *Client) count(column, vault string, cells, sent, requests int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stats == nil {
		c.stats = map[string]*Count{}
	}
	s := c.stats[column]
	if s == nil {
		s = &Count{Column: column, Vault: vault}
		c.stats[column] = s
	}
	s.Cells += int64(cells)
	s.Sent += int64(sent)
	s.Requests += int64(requests)
}

// New builds a client. It refuses a vault address it would send a card
// number over in the clear, unless the caller opted in.
func New(cfg Config) (*Client, error) {
	if cfg.Batch <= 0 {
		cfg.Batch = DefaultBatch
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = DefaultConcurrency
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = DefaultTimeout
	}
	for _, u := range []struct{ name, uri string }{{EnvCustodyURI, cfg.CustodyURI}, {EnvKeyringURI, cfg.KeyringURI}} {
		if u.uri == "" {
			continue
		}
		plain, err := checkEndpoint(u.name, u.uri, cfg.AllowLoopbackHTTP)
		if err != nil {
			return nil, err
		}
		if plain {
			fmt.Fprintf(os.Stderr, "WARNING: %s is plain http:// to the loopback address %s, allowed by %s=1: "+
				"for a development or test vault on this host only, never production\n", u.name, u.uri, EnvAllowLoopbackHTTP)
		}
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = cfg.Proxy
	if tr.Proxy == nil {
		tr.Proxy = proxyenv.Proxy
	}
	tr.MaxIdleConnsPerHost = cfg.Concurrency
	tr.MaxIdleConns = cfg.Concurrency * 2
	if cfg.TLS != nil {
		tr.TLSClientConfig = cfg.TLS
	} else {
		tr.TLSClientConfig = &tls.Config{MinVersion: tlsmin.Version()}
	}
	return &Client{
		cfg: cfg,
		http: &http.Client{
			Timeout:   cfg.Timeout,
			Transport: tr,
			// A redirect would replay the token and the values to an address
			// nobody configured.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errRedirect
			},
		},
		sem:     make(chan struct{}, cfg.Concurrency),
		backoff: 250 * time.Millisecond,
	}, nil
}

var errRedirect = errors.New("vault redirects are not followed")

func checkEndpoint(name, raw string, allowLoopbackHTTP bool) (plain bool, err error) {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return false, fmt.Errorf("%s is not a URL", name)
	}
	switch u.Scheme {
	case "https":
		return false, nil
	case "http":
		if !isLoopback(u.Hostname()) {
			return false, fmt.Errorf("%s is http:// to %s: the vault is reached over https only; "+
				"plain http is accepted only to a loopback address with %s=1", name, u.Hostname(), EnvAllowLoopbackHTTP)
		}
		if !allowLoopbackHTTP {
			return false, fmt.Errorf("%s is http:// to the loopback address %s: use https, or set %s=1 for a "+
				"development or test vault on this host", name, u.Hostname(), EnvAllowLoopbackHTTP)
		}
		return true, nil
	default:
		return false, fmt.Errorf("%s has scheme %q; use https", name, u.Scheme)
	}
}

func isLoopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// Request is what every reveal request declares. Block, Name and Protection
// are not sent: they key the run's accounting (see Ledger).
type Request struct {
	Purpose string
	Column  string
	Class   string
	QueryID string

	Block      string
	Name       string
	Protection string
}

// Detokenize reveals card numbers from Artio Custody. The answer is
// positional; duplicate tokens are sent once.
func (c *Client) Detokenize(ctx context.Context, req Request, tokens []string) ([]string, error) {
	if c.cfg.CustodyURI == "" {
		return nil, &Error{Column: req.Column, msg: EnvCustodyURI + " is not set; vault-token columns are revealed by Artio Custody"}
	}
	return c.reveal(ctx, c.cfg.CustodyURI+DetokenizePath, req, nil, tokens)
}

// Decrypt opens values under their subjects' keys in Artio Keyring.
// subjects[i] owns values[i]; the answer is positional.
func (c *Client) Decrypt(ctx context.Context, req Request, subjects, values []string) ([]string, error) {
	if c.cfg.KeyringURI == "" {
		return nil, &Error{Column: req.Column, msg: EnvKeyringURI + " is not set; encrypt columns are revealed by Artio Keyring"}
	}
	if len(subjects) != len(values) {
		return nil, &Error{Column: req.Column, msg: fmt.Sprintf("%d subjects for %d values", len(subjects), len(values))}
	}
	return c.reveal(ctx, c.cfg.KeyringURI+DecryptPath, req, subjects, values)
}

// reveal deduplicates, splits into batches, runs them under the client's
// concurrency, and puts the answers back in place.
func (c *Client) reveal(ctx context.Context, endpoint string, req Request, subjects, values []string) ([]string, error) {
	out := make([]string, len(values))
	if len(values) == 0 {
		return out, nil
	}
	// Distinct (subject, value) pairs, in first-seen order.
	type key struct{ s, v string }
	at := make(map[key]int, len(values))
	pos := make([]int, len(values))
	var uSubj, uVal []string
	for i, v := range values {
		k := key{v: v}
		if subjects != nil {
			k.s = subjects[i]
		}
		j, seen := at[k]
		if !seen {
			j = len(uVal)
			at[k] = j
			uVal = append(uVal, v)
			if subjects != nil {
				uSubj = append(uSubj, k.s)
			}
		}
		pos[i] = j
	}

	answers := make([]string, len(uVal))
	errs := make(chan error, (len(uVal)+c.cfg.Batch-1)/c.cfg.Batch)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	pending := 0
	for lo := 0; lo < len(uVal); lo += c.cfg.Batch {
		hi := min(lo+c.cfg.Batch, len(uVal))
		select {
		case c.sem <- struct{}{}:
		case <-ctx.Done():
			// An earlier batch failed and cancelled the rest.
			goto wait
		}
		pending++
		go func(lo, hi int) {
			defer func() { <-c.sem }()
			var s []string
			if subjects != nil {
				s = uSubj[lo:hi]
			}
			got, err := c.batch(ctx, endpoint, req, s, uVal[lo:hi])
			if err == nil {
				copy(answers[lo:hi], got)
			} else {
				cancel()
			}
			errs <- err
		}(lo, hi)
	}
wait:
	var first error
	for ; pending > 0; pending-- {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	if first == nil && ctx.Err() != nil {
		first = &Error{Column: req.Column, msg: "cancelled: " + ctx.Err().Error()}
	}
	if first != nil {
		return nil, first
	}
	for i := range out {
		out[i] = answers[pos[i]]
	}
	vault := "custody"
	if subjects != nil {
		vault = "keyring"
	}
	c.count(req.Column, vault, len(values), len(uVal), (len(uVal)+c.cfg.Batch-1)/c.cfg.Batch)
	return out, nil
}

type wireRequest struct {
	Purpose  string   `json:"purpose"`
	Column   string   `json:"column"`
	Class    string   `json:"class"`
	QueryID  string   `json:"query_id,omitempty"`
	Tokens   []string `json:"tokens,omitempty"`
	Subjects []string `json:"subjects,omitempty"`
	Values   []string `json:"values,omitempty"`
}

// batch sends one request, retrying what may succeed on a retry inside the
// batch's time budget.
func (c *Client) batch(ctx context.Context, endpoint string, req Request, subjects, values []string) ([]string, error) {
	w := wireRequest{Purpose: req.Purpose, Column: req.Column, Class: req.Class, QueryID: req.QueryID}
	if subjects == nil {
		w.Tokens = values
	} else {
		w.Subjects, w.Values = subjects, values
	}
	body, err := json.Marshal(w)
	if err != nil {
		return nil, &Error{Column: req.Column, msg: "encoding the request failed"}
	}
	// The batch's own number, the same at each try: when the vault answered and
	// the answer did not arrive, the next try is not charged to the grant again.
	// A vault of an earlier release does not look at it.
	number := rand.Text()
	ctx, cancel := context.WithTimeout(ctx, MaxElapsed)
	defer cancel()

	var last *attemptError
	for attempt := 1; attempt <= MaxAttempts; attempt++ {
		if attempt > 1 {
			wait := c.backoff << (attempt - 2)
			if last != nil && last.retryAfter > wait {
				wait = last.retryAfter
			}
			if dl, ok := ctx.Deadline(); ok && time.Until(dl) < wait {
				break // the budget would run out waiting
			}
			select {
			case <-ctx.Done():
				return nil, last.err()
			case <-time.After(wait):
			}
		}
		got, id, attemptErr := c.attempt(ctx, endpoint, req.Column, number, body, len(values))
		if attemptErr == nil {
			c.ledger.answered(req, id, len(values))
			return got, nil
		}
		last = attemptErr
		if !attemptErr.retryable {
			c.ledger.refused(req, attemptErr.e)
			return nil, attemptErr.err()
		}
	}
	if last != nil {
		c.ledger.refused(req, last.e)
	}
	return nil, last.err()
}

// attemptError is one failed attempt, with whether it may be tried again.
type attemptError struct {
	e          *Error
	retryable  bool
	retryAfter time.Duration
}

func (a *attemptError) err() error {
	if a == nil {
		return &Error{msg: "no attempt was made inside the time budget"}
	}
	return a.e
}

// attempt sends the request once. On an answer it also returns the vault's
// request id, from the X-Request-Id header both vaults echo.
func (c *Client) attempt(ctx context.Context, endpoint, column, number string, body []byte, want int) ([]string, string, *attemptError) {
	token, err := c.token()
	if err != nil {
		return nil, "", &attemptError{e: &Error{Column: column, msg: err.Error()}}
	}
	hreq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, "", &attemptError{e: &Error{Column: column, msg: "building the request failed"}}
	}
	hreq.Header.Set("Content-Type", "application/json")
	hreq.Header.Set("Authorization", "Bearer "+token)
	hreq.Header.Set(BatchHeader, number)
	resp, err := c.http.Do(hreq)
	if err != nil {
		if errors.Is(err, errRedirect) {
			return nil, "", &attemptError{e: &Error{Column: column, msg: "the vault answered with a redirect, which is not followed"}}
		}
		// A transport error can quote the URL, never the body.
		return nil, "", &attemptError{e: &Error{Column: column, msg: "the vault could not be reached: " + transportReason(err)}, retryable: true}
	}
	defer resp.Body.Close()
	id := safeRequestID(resp.Header.Get("X-Request-Id"))

	if resp.StatusCode != http.StatusOK {
		var detail struct {
			Reason string `json:"reason"`
		}
		payload, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<10))
		_ = json.Unmarshal(payload, &detail)
		e := &Error{Column: column, Status: resp.StatusCode, Reason: safeReason(detail.Reason), RequestID: id, msg: "the vault refused"}
		if e.Code() == CodeFailed {
			e.msg = "the vault did not answer"
		}
		a := &attemptError{e: e}
		switch resp.StatusCode {
		case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			a.retryable = true
			if s, err := strconv.Atoi(strings.TrimSpace(resp.Header.Get("Retry-After"))); err == nil && s > 0 {
				a.retryAfter = time.Duration(s) * time.Second
			}
		}
		return nil, id, a
	}
	var out struct {
		Values []*string `json:"values"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxResponse)).Decode(&out); err != nil {
		return nil, id, &attemptError{e: &Error{Column: column, Status: resp.StatusCode, RequestID: id, msg: "the vault's answer did not decode"}}
	}
	if len(out.Values) != want {
		return nil, id, &attemptError{e: &Error{Column: column, Status: resp.StatusCode, RequestID: id,
			msg: fmt.Sprintf("the vault answered %d values for %d; the answer is positional", len(out.Values), want)}}
	}
	vals := make([]string, want)
	for i, v := range out.Values {
		if v == nil {
			// A gap is not a clear value. Failing is the only answer that
			// cannot be mistaken for one.
			return nil, id, &attemptError{e: &Error{Column: column, Status: resp.StatusCode, RequestID: id,
				msg: fmt.Sprintf("the vault answered null at position %d", i)}}
		}
		vals[i] = *v
	}
	return vals, id, nil
}

// token reads the workload identity token, every time: a projected token is
// rotated in place, and a run outlives one.
func (c *Client) token() (string, error) {
	if c.cfg.TokenFile == "" {
		return "", fmt.Errorf("%s is not set; a reveal presents the run's workload identity token", EnvTokenFile)
	}
	b, err := os.ReadFile(c.cfg.TokenFile)
	if err != nil {
		return "", fmt.Errorf("reading the workload identity token (%s): %w", EnvTokenFile, errors.Unwrap(err))
	}
	t := strings.TrimSpace(string(b))
	if t == "" {
		return "", fmt.Errorf("the workload identity token file (%s) is empty", EnvTokenFile)
	}
	return t, nil
}

// transportReason is the part of a transport error worth reporting.
func transportReason(err error) string {
	var op *net.OpError
	if errors.As(err, &op) && op.Err != nil {
		return op.Err.Error()
	}
	var ue *url.Error
	if errors.As(err, &ue) && ue.Err != nil {
		return ue.Err.Error()
	}
	return err.Error()
}

// safeReason keeps a vault's reason code only when it looks like one.
func safeReason(s string) string {
	if len(s) > 40 {
		return ""
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return ""
		}
	}
	return s
}
