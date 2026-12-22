// Package observe turns a run's result into the gauges an operator watches.
//
// artio-run reports each run to a Prometheus Pushgateway as a set of
// last-run gauges, and the platform's Grafana dashboard reads them; artio-etl
// reported nothing, so a day's aggregation was invisible where its ingestion
// was not. The same shape is used here, with the same conventions — one
// group per pipeline, every metric a gauge, a PUT that replaces the group —
// so the two products share one dashboard folder and one set of rules.
//
// It is written against the stdlib rather than the obs module the other
// products share: artio-etl is its own module in its own repository, and a
// hundred lines of text exposition is cheaper than a cross-repository
// dependency for it.
package observe

import (
	"context"
	"encoding/base64"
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
	"github.com/xogtatech/artio-etl/internal/runner"
)

// Job is the Pushgateway job every artio-etl push belongs to; the pipeline is
// the grouping label under it.
const Job = "artio-etl"

type gauge struct {
	name, help string
	labels     map[string]string
	value      float64
}

// Gauges is the set of last-run gauges for a result, in a fixed order.
func Gauges(res *runner.Result) []gauge {
	p := map[string]string{"pipeline": res.Pipeline}
	with := func(kv ...string) map[string]string {
		m := map[string]string{"pipeline": res.Pipeline}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = kv[i+1]
		}
		return m
	}
	succeeded := 0.0
	if res.Status == "succeeded" {
		succeeded = 1
	}
	var started float64
	if t, err := time.Parse(time.RFC3339, res.StartedAt); err == nil {
		started = float64(t.Unix())
	}
	ms, _ := strconv.ParseFloat(res.Duration, 64)
	out := []gauge{
		{"artio_etl_info", "The last run of each pipeline: its id and outcome.", with("run_id", res.RunID, "status", res.Status), 1},
		{"artio_etl_last_started_timestamp_seconds", "When the last run started.", p, started},
		{"artio_etl_last_duration_seconds", "How long the last run took.", p, ms / 1000},
		{"artio_etl_last_succeeded", "1 if the last run succeeded, else 0.", p, succeeded},
		{"artio_etl_last_quality_violations", "Quality violations the last run reported.", p, float64(len(res.Violations))},
	}
	for _, k := range sortedKeys(res.RowsRead) {
		out = append(out, gauge{"artio_etl_last_rows_read", "Rows each source delivered to the last run.", with("source", k), float64(res.RowsRead[k])})
	}
	for _, sk := range res.SkippedRecords {
		out = append(out, gauge{"artio_etl_last_rows_skipped", "Source records the last run dropped because they did not decode.", with("source", sk.Block), float64(sk.Count)})
	}
	for _, k := range sortedKeys64(res.Nodes) {
		out = append(out, gauge{"artio_etl_last_node_rows", "Rows each node produced in the last run.", with("node", k), float64(res.Nodes[k])})
	}
	for _, t := range res.Targets {
		out = append(out, gauge{"artio_etl_last_rows_written", "Rows the last run wrote to each target.", with("table", t.Table, "mode", t.Mode), float64(t.RowCount)})
	}
	for _, m := range res.Merges {
		for name, n := range map[string]int64{"written": int64(m.RowsWritten), "closed": int64(m.RowsClosed), "deleted": int64(m.RowsDeleted), "unchanged": int64(m.RowsUnchanged)} {
			out = append(out, gauge{"artio_etl_last_merge_rows", "What a historized merge did in the last run, by outcome.", with("table", m.Table, "outcome", name), float64(n)})
		}
	}
	return out
}

// Exposition renders the gauges in the Prometheus text format, one TYPE line
// per metric name. The gateway refuses a group whose types disagree with an
// earlier push of the same name, so every metric here is a gauge, always.
func Exposition(gs []gauge) string {
	var b strings.Builder
	typed := map[string]bool{}
	byName := map[string][]gauge{}
	var order []string
	for _, g := range gs {
		if !typed[g.name] {
			typed[g.name] = true
			order = append(order, g.name)
		}
		byName[g.name] = append(byName[g.name], g)
	}
	for _, name := range order {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n", name, byName[name][0].help, name)
		for _, g := range byName[name] {
			keys := make([]string, 0, len(g.labels))
			for k := range g.labels {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			parts := make([]string, len(keys))
			for i, k := range keys {
				parts[i] = k + "=\"" + escape(g.labels[k]) + "\""
			}
			fmt.Fprintf(&b, "%s{%s} %s\n", name, strings.Join(parts, ","), strconv.FormatFloat(g.value, 'g', -1, 64))
		}
	}
	return b.String()
}

// pushTimeout bounds one push, redirects included: a gateway that accepts
// the connection and never answers does not hold the run's exit.
var pushTimeout = 30 * time.Second

// Stderr is where the plain-http warning goes; tests replace it.
var Stderr io.Writer = os.Stderr

var warned sync.Map

// Push replaces the pipeline's group on the gateway with the result's gauges,
// and records the gateway's origin and transport in res.MetricsPush.
//
// The gateway is the customer's observability infrastructure, so the rules
// are artio-ingest's artio-obs Push (artio-etl ADR 0004): plain http to it is
// allowed, warned once per process and recorded, never refused; user info in
// the address is refused, as a credential is never put in a URL; a redirect
// is followed only to the same scheme, host and port; the proxy rule is the
// estate's (internal/proxyenv); a push is bounded by a timeout; and an error
// names the gateway's origin only, never its path, query or user info.
func Push(ctx context.Context, gateway string, res *runner.Result) error {
	if gateway == "" {
		return fmt.Errorf("metrics: no pushgateway address")
	}
	if res.Pipeline == "" {
		return fmt.Errorf("metrics: the result names no pipeline")
	}
	gw, err := checkGateway(gateway, false)
	if err != nil {
		return fmt.Errorf("metrics: %w", err)
	}
	res.MetricsPush = &runner.MetricsPush{Origin: gw.origin, Transport: gw.transport}
	if gw.transport == transportPlaintext && !gw.loopback {
		if _, done := warned.LoadOrStore(gw.origin, true); !done {
			fmt.Fprintf(Stderr, "WARNING: the Pushgateway address is plain http to %s: what is sent there is unencrypted on the network. Allowed (the destination is the customer's), and recorded.\n", gw.origin)
		}
	}
	u := strings.TrimRight(strings.TrimSpace(gateway), "/") + "/metrics/job/" + url.PathEscape(Job) + "/" + groupingPair("pipeline", res.Pipeline)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, strings.NewReader(Exposition(Gauges(res))))
	if err != nil {
		return fmt.Errorf("metrics: push to %s: the address is not a URL", gw.origin)
	}
	req.Header.Set("Content-Type", "text/plain; version=0.0.4")
	client := &http.Client{Transport: proxyenv.Transport(), CheckRedirect: sameOrigin, Timeout: pushTimeout}
	resp, err := client.Do(req)
	if err != nil {
		// url.Error quotes the whole request URL; only the cause is kept.
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return fmt.Errorf("metrics: push to %s: %w", gw.origin, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("metrics: pushgateway %s returned %d: %s", gw.origin, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return nil
}

// groupingPair is one Pushgateway grouping label and its value as path
// segments. The gateway reads the path as label/value pairs, so a value that
// is not plainly one segment (a "/", a "%", a dot segment, anything outside
// letters, digits, "_", "-" and ".") goes in the gateway's base64 form,
// <label>@base64/<URL-safe base64, padded>, as artio-ingest's artio-obs
// pushes: it stays one value and never decodes into further labels.
func groupingPair(label, value string) string {
	if plainSegment(value) {
		return label + "/" + value
	}
	return label + "@base64/" + base64.URLEncoding.EncodeToString([]byte(value))
}

func plainSegment(v string) bool {
	if v == "" || v == "." || v == ".." {
		return false
	}
	for _, c := range v {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_' || c == '-' || c == '.') {
			return false
		}
	}
	return true
}

const (
	transportTLS       = "tls"
	transportPlaintext = "plaintext"
)

type gatewayAddress struct {
	origin, transport string
	loopback          bool
}

// checkGateway checks the gateway's address. The scheme must be http or https
// with a host; user info is refused. credential says whether the request
// carries one (an Authorization header): then plain http is refused unless the
// host is a loopback address. Neither the URL nor a credential is echoed.
func checkGateway(raw string, credential bool) (gatewayAddress, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return gatewayAddress{}, fmt.Errorf("the Pushgateway address is not a URL")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return gatewayAddress{}, fmt.Errorf("the Pushgateway address has scheme %q; use https (or http)", u.Scheme)
	}
	if u.Hostname() == "" {
		return gatewayAddress{}, fmt.Errorf("the Pushgateway address names no host")
	}
	if u.User != nil {
		return gatewayAddress{}, fmt.Errorf("the Pushgateway address carries user info in the URL; a credential is never put in a URL")
	}
	host := u.Hostname()
	ip := net.ParseIP(host)
	gw := gatewayAddress{
		origin:    scheme + "://" + u.Host,
		transport: transportTLS,
		loopback:  strings.EqualFold(host, "localhost") || (ip != nil && ip.IsLoopback()),
	}
	if scheme == "http" {
		gw.transport = transportPlaintext
		if credential && !gw.loopback {
			return gatewayAddress{}, fmt.Errorf("the Pushgateway address is plain http to %s and the request carries a credential: a credential is sent over http only to a loopback address; use https", u.Host)
		}
	}
	return gw, nil
}

// sameOrigin is an http.Client CheckRedirect: a redirect is followed only when
// it keeps the scheme, host and port of the first request.
func sameOrigin(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	from := via[0].URL
	if !strings.EqualFold(req.URL.Scheme, from.Scheme) || hostPort(req.URL) != hostPort(from) {
		return fmt.Errorf("refused a redirect from %s://%s to %s://%s: a redirect is followed only to the same scheme, host and port",
			from.Scheme, from.Host, req.URL.Scheme, req.URL.Host)
	}
	return nil
}

func hostPort(u *url.URL) string {
	port := u.Port()
	if port == "" {
		port = map[string]string{"https": "443", "http": "80"}[strings.ToLower(u.Scheme)]
	}
	return net.JoinHostPort(strings.ToLower(u.Hostname()), port)
}

func escape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace(s)
}

func sortedKeys(m map[string]int64) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}

func sortedKeys64(m map[string]int) []string {
	ks := make([]string, 0, len(m))
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	return ks
}
