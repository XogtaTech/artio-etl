package reveal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
)

// idVault answers with X-Request-Id, as both vaults do, and refuses from
// request refuseFrom on (0 never).
type idVault struct {
	n          atomic.Int32
	refuseFrom int32
	header     func(n int32) string
}

func (v *idVault) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n := v.n.Add(1)
	id := fmt.Sprintf("rq-%d", n)
	if v.header != nil {
		id = v.header(n)
	}
	w.Header().Set("X-Request-Id", id)
	var req wireRequest
	_ = json.NewDecoder(r.Body).Decode(&req)
	if v.refuseFrom > 0 && n >= v.refuseFrom {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"reason":"no-grant"}`))
		return
	}
	out := make([]string, len(req.Tokens))
	for i, t := range req.Tokens {
		out[i] = "PAN-" + t
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"values": out})
}

func cardRequest() Request {
	return Request{Purpose: "chargeback", Column: "raw.card_txn.card_number", Class: "pci", QueryID: "run",
		Block: "out", Name: "card_number", Protection: "vault-token"}
}

func TestTheLedgerCountsAnsweredRequestsAndKeepsTheirIDs(t *testing.T) {
	v := &idVault{}
	c, _ := newClient(t, v, 2)
	if _, err := c.Detokenize(context.Background(), cardRequest(), []string{"a", "b", "a", "c", "d"}); err != nil {
		t.Fatal(err)
	}
	got := c.Ledger()
	if len(got) != 1 {
		t.Fatalf("%+v", got)
	}
	e := got[0]
	// Four distinct values, two per request.
	if e.Requests != 2 || e.Values != 4 || len(e.RequestIDs) != 2 || e.Failure != nil || e.RequestIDsTruncated {
		t.Fatalf("%+v", e)
	}
	if e.Block != "out" || e.Name != "card_number" || e.Column != "raw.card_txn.card_number" || e.Protection != "vault-token" ||
		e.Purpose != "chargeback" || e.Class != "pci" {
		t.Fatalf("%+v", e)
	}
	raw, _ := json.Marshal(got)
	if strings.Contains(string(raw), "PAN-") || strings.Contains(string(raw), `"a"`) || strings.Contains(string(raw), "tok-one") {
		t.Fatalf("the ledger carries a value or the token: %s", raw)
	}
}

func TestARefusalIsRecordedWithItsRequestID(t *testing.T) {
	v := &idVault{refuseFrom: 2}
	c, _ := newClient(t, v, 1)
	// One request at a time, so the second is the one refused.
	c.sem = make(chan struct{}, 1)
	_, err := c.Detokenize(context.Background(), cardRequest(), []string{"a", "b", "c"})
	var re *Error
	if !errors.As(err, &re) || re.RequestID != "rq-2" || !strings.Contains(err.Error(), "request id rq-2") {
		t.Fatalf("%v", err)
	}
	e := c.Ledger()[0]
	if e.Requests != 1 || e.Failure == nil || e.Failure.RequestID != "rq-2" || e.Failure.Reason != "no-grant" ||
		e.Failure.Status != http.StatusForbidden || e.Failure.Code != CodeRefused ||
		len(e.RefusedRequestIDs) != 1 || e.RefusedRequestIDs[0] != "rq-2" {
		t.Fatalf("%+v %+v", e, e.Failure)
	}
}

func TestRequestIDsAreCappedAndAStrangeOneIsDropped(t *testing.T) {
	v := &idVault{header: func(n int32) string {
		if n == 1 {
			return "not an id <script>"
		}
		return fmt.Sprintf("rq-%d", n)
	}}
	c, _ := newClient(t, v, 1)
	req := cardRequest()
	for i := 0; i < MaxRequestIDs+5; i++ {
		c.ledger.answered(req, fmt.Sprintf("id-%d", i), 1)
	}
	e := c.Ledger()[0]
	if len(e.RequestIDs) != MaxRequestIDs || !e.RequestIDsTruncated || e.Requests != MaxRequestIDs+5 {
		t.Fatalf("ids %d truncated %v requests %d", len(e.RequestIDs), e.RequestIDsTruncated, e.Requests)
	}
	c2, _ := newClient(t, v, 1)
	if _, err := c2.Detokenize(context.Background(), cardRequest(), []string{"x"}); err != nil {
		t.Fatal(err)
	}
	if ids := c2.Ledger()[0].RequestIDs; len(ids) != 0 {
		t.Fatalf("a header that is not an id was kept: %v", ids)
	}
}
