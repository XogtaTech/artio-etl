package reveal

import (
	"sync"
)

// MaxRequestIDs bounds the request ids kept per column. A run that sends
// more keeps the first ones and says it stopped (RequestIDsTruncated); the
// counts stay exact.
const MaxRequestIDs = 10000

// ColumnReveals is what one revealed column asked of its vault during a run:
// how many requests the vault answered, how many values they carried, and
// the vault's id for each, so an auditor can join the run to the vault's
// audit lines. It never holds a value, a token or a subject.
type ColumnReveals struct {
	Block string `json:"block"`
	Name  string `json:"name"`
	// Column is the column as the grant names it, the label every request
	// carried.
	Column     string `json:"column"`
	Protection string `json:"protection"`
	Purpose    string `json:"purpose"`
	Class      string `json:"class"`
	// Requests counts the requests the vault answered with values, and
	// Values the values those requests carried (each distinct value of a
	// batch once).
	Requests int64 `json:"requests"`
	Values   int64 `json:"values"`
	// RequestIDs are the vault's X-Request-Id of each answered request, in
	// the order the answers arrived, at most MaxRequestIDs of them.
	RequestIDs          []string `json:"requestIds"`
	RequestIDsTruncated bool     `json:"requestIdsTruncated,omitempty"`
	// Failure is the request that ended this column's reveal, when one did:
	// a refusal, or an answer that could not be used.
	Failure *RequestFailure `json:"failure,omitempty"`
	// RefusedRequestIDs are the vault's ids of every request that failed,
	// not only the first: batches are revealed several at a time, so more
	// than one can be refused, and each is a line in the vault's audit.
	RefusedRequestIDs []string `json:"refusedRequestIds,omitempty"`
}

// RequestFailure is the request a reveal stopped at.
type RequestFailure struct {
	Code      string `json:"code"`
	Status    int    `json:"status,omitempty"`
	Reason    string `json:"reason,omitempty"`
	RequestID string `json:"requestId,omitempty"`
}

type ledgerKey struct{ block, name string }

// ledger is the client's accounting, safe for its concurrent batches.
type ledger struct {
	mu    sync.Mutex
	order []ledgerKey
	cols  map[ledgerKey]*ColumnReveals
}

func (l *ledger) entry(req Request) *ColumnReveals {
	k := ledgerKey{req.Block, req.Name}
	if l.cols == nil {
		l.cols = map[ledgerKey]*ColumnReveals{}
	}
	e, ok := l.cols[k]
	if !ok {
		e = &ColumnReveals{
			Block: req.Block, Name: req.Name, Column: req.Column, Protection: req.Protection,
			Purpose: req.Purpose, Class: req.Class, RequestIDs: []string{},
		}
		l.cols[k] = e
		l.order = append(l.order, k)
	}
	return e
}

// declare lists a column before any request, so a column the run never
// had to ask about still appears with zero requests.
func (l *ledger) declare(req Request) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entry(req)
}

func (l *ledger) answered(req Request, id string, values int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.entry(req)
	e.Requests++
	e.Values += int64(values)
	if id == "" {
		return
	}
	if len(e.RequestIDs) < MaxRequestIDs {
		e.RequestIDs = append(e.RequestIDs, id)
	} else {
		e.RequestIDsTruncated = true
	}
}

func (l *ledger) refused(req Request, err *Error) {
	if err == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.entry(req)
	if err.RequestID != "" && len(e.RefusedRequestIDs) < MaxRequestIDs {
		e.RefusedRequestIDs = append(e.RefusedRequestIDs, err.RequestID)
	}
	// The first failure is the one that stopped the column; a concurrent
	// batch that failed after it was cancelled by it.
	if e.Failure == nil {
		e.Failure = &RequestFailure{Code: err.Code(), Status: err.Status, Reason: err.Reason, RequestID: err.RequestID}
	}
}

// Ledger returns what every revealed column asked of its vault so far, in
// the order the columns were first seen. It is a copy.
func (c *Client) Ledger() []ColumnReveals {
	if c == nil {
		return nil
	}
	l := &c.ledger
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]ColumnReveals, 0, len(l.order))
	for _, k := range l.order {
		e := *l.cols[k]
		e.RequestIDs = append([]string{}, e.RequestIDs...)
		if e.Failure != nil {
			f := *e.Failure
			e.Failure = &f
		}
		out = append(out, e)
	}
	return out
}

// safeRequestID keeps a vault's request id only when it looks like one: it
// is copied into the run's result, which is not a place for whatever a
// misbehaving server put in a header.
func safeRequestID(s string) string {
	if s == "" || len(s) > 128 {
		return ""
	}
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' || r == '.' || r == ':') {
			return ""
		}
	}
	return s
}
