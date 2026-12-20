package reveal

import (
	"context"
	"errors"
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test code
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// cardsBlock reveals card (vault-token) and email (encrypt under cust).
var cardsBlock = contract.Block{
	Name:   "df_cards",
	Source: contract.Source{Kind: "iceberg", Table: "raw.cards"},
	Columns: []contract.Column{
		{Name: "cust", Type: "string", Keep: true},
		{Name: "card", Type: "string", Keep: true,
			Reveal: &contract.Reveal{Protection: contract.RevealVaultToken, Purpose: "chargeback", Class: "pci"}},
		{Name: "email", Type: "string", Keep: true,
			Reveal: &contract.Reveal{Protection: contract.RevealEncrypt, Purpose: "chargeback", Class: "pii",
				SubjectColumn: "cust", SubjectType: "customer"}},
	},
}

var cardsFields = []frame.Field{{Name: "cust", Kind: frame.KindString}, {Name: "card", Kind: frame.KindString}, {Name: "email", Kind: frame.KindString}}

func textCol(f frame.Field, vals []string) *frame.Column {
	c := frame.NewColumnFor(f, len(vals))
	c.AppendText(vals, func(int) bool { return false })
	return c
}

// batches is n frames of rows rows each; frame i, row r holds card t<i>_<r>.
// read counts the frames produced; closed is set when the source returns,
// as a cursor closes.
func batches(n, rows int, failAt int) (frame.Stream, *atomic.Int32, *atomic.Bool) {
	var read atomic.Int32
	var closed atomic.Bool
	return func(yield func(*frame.Frame, error) bool) {
		defer closed.Store(true)
		for i := 0; i < n; i++ {
			if i == failAt {
				yield(nil, errors.New("the source dropped"))
				return
			}
			read.Add(1)
			cust, card, email := make([]string, rows), make([]string, rows), make([]string, rows)
			for r := range rows {
				cust[r] = fmt.Sprint(r % 7)
				card[r] = fmt.Sprintf("t%d_%d", i, r)
				email[r] = fmt.Sprintf("e%d_%d", i, r)
			}
			f := frame.NewFromColumns(cardsFields, []*frame.Column{
				textCol(cardsFields[0], cust), textCol(cardsFields[1], card), textCol(cardsFields[2], email)})
			if !yield(f, nil) {
				return
			}
		}
	}, &read, &closed
}

// slowVault answers after a random few milliseconds, so batches finish out
// of the order they were sent.
func slowVault() http.Handler {
	fv := &fakeVault{}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(time.Duration(rand.Intn(5)) * time.Millisecond)
		fv.ServeHTTP(w, r)
	})
}

// Batches are revealed several at once and handed on in the order read,
// both columns of each revealed, and the run's counts add up.
func TestAStreamRevealsBatchesInOrder(t *testing.T) {
	c, _ := newClient(t, slowVault(), 3)
	c.cfg.Concurrency = 4
	in, _, _ := batches(12, 10, -1)
	out, err := Stream(context.Background(), in, cardsFields, cardsBlock, c, "run-1")
	if err != nil {
		t.Fatal(err)
	}
	i := 0
	for f, err := range out {
		if err != nil {
			t.Fatal(err)
		}
		for r := 0; r < f.NumRows(); r++ {
			if got, want := f.At(r, 1).String(), fmt.Sprintf("PAN-t%d_%d", i, r); got != want {
				t.Fatalf("batch %d row %d card = %q, want %q", i, r, got, want)
			}
			if got, want := f.At(r, 2).String(), fmt.Sprintf("clear-e%d_%d@customer:%d", i, r, r%7); got != want {
				t.Fatalf("batch %d row %d email = %q, want %q", i, r, got, want)
			}
		}
		i++
	}
	if i != 12 {
		t.Fatalf("batches = %d, want 12", i)
	}
	for _, s := range c.Stats() {
		if s.Cells != 120 || s.Sent != 120 || s.Requests != 12*4 {
			t.Errorf("count %+v, want 120 cells, 120 sent, 48 requests", s)
		}
	}
}

// A consumer that stops early stops the reader: by the time the loop is
// left, the source has returned (its cursor closed) and it read only a few
// batches ahead.
func TestAStreamStoppedEarlyClosesTheSource(t *testing.T) {
	c, _ := newClient(t, slowVault(), 4)
	c.cfg.Concurrency = 2
	in, read, closed := batches(1000, 8, -1)
	out, _ := Stream(context.Background(), in, cardsFields, cardsBlock, c, "run-1")
	n := 0
	for _, err := range out {
		if err != nil {
			t.Fatal(err)
		}
		if n++; n == 3 {
			break
		}
	}
	if !closed.Load() {
		t.Error("the source was still open after the consumer left")
	}
	// The most the reader can have read: the 3 taken, the queue's depth, one
	// batch blocked at the send when the consumer took its third, and the one
	// it pulled after that send went through, before it saw the cancel.
	if r := read.Load(); r > int32(3+c.depth()+2) {
		t.Errorf("the reader ran %d batches ahead of a consumer that took 3", r)
	}
}

// A source error ends the stream with that error, after the batches before it.
func TestAStreamCarriesTheSourceError(t *testing.T) {
	c, _ := newClient(t, slowVault(), 4)
	in, _, _ := batches(10, 4, 5)
	out, _ := Stream(context.Background(), in, cardsFields, cardsBlock, c, "run-1")
	n := 0
	var last error
	for _, err := range out {
		if err != nil {
			last = err
			break
		}
		n++
	}
	if n != 5 || last == nil || !strings.Contains(last.Error(), "the source dropped") {
		t.Fatalf("batches %d, error %v", n, last)
	}
}

// A refusal fails the stream; no batch after it is handed on.
func TestAStreamFailsOnARefusal(t *testing.T) {
	fv := &fakeVault{status: func(n int) (int, string) {
		if n > 6 {
			return http.StatusForbidden, "volume"
		}
		return 0, ""
	}}
	c, _ := newClient(t, fv, 100)
	in, _, _ := batches(50, 4, -1)
	out, _ := Stream(context.Background(), in, cardsFields, cardsBlock, c, "run-1")
	var last error
	for _, err := range out {
		if err != nil {
			last = err
		}
	}
	var re *Error
	if !errors.As(last, &re) || re.Code() != CodeRefused {
		t.Fatalf("error %v", last)
	}
}
