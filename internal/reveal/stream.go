package reveal

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/frame"
)

// Check refuses, before anything is read, a document that reveals through a
// vault this run has no address for.
func (c *Client) Check(doc *contract.Document) error {
	for _, b := range doc.Pipeline.Blocks {
		for _, col := range b.Columns {
			if col.Reveal == nil {
				continue
			}
			switch col.Reveal.Protection {
			case contract.RevealVaultToken:
				if c.cfg.CustodyURI == "" {
					return &Error{Column: b.RevealLabel(col), permanent: true, msg: EnvCustodyURI + " is not set; vault-token columns are revealed by Artio Custody"}
				}
			case contract.RevealEncrypt:
				if c.cfg.KeyringURI == "" {
					return &Error{Column: b.RevealLabel(col), permanent: true, msg: EnvKeyringURI + " is not set; encrypt columns are revealed by Artio Keyring"}
				}
			}
		}
	}
	if c.cfg.TokenFile == "" {
		return &Error{permanent: true, msg: EnvTokenFile + " is not set; a reveal presents the run's workload identity token"}
	}
	return nil
}

// spec is one revealed column resolved against the source's fields.
type spec struct {
	index   int // the value column in the batch
	subject int // the subject column, -1 for vault-token
	col     contract.Column
	req     Request
}

// Stream reveals the block's revealed columns in every batch of a source's
// stream, before anything else in the block sees it. The input frames are not
// changed: each output frame shares the untouched columns and carries a new
// column for each revealed one.
//
// A revealed column the read did not select (a narrow first pass) is left
// alone; one whose subject column was not selected fails, since its values
// cannot be opened.
func Stream(ctx context.Context, in frame.Stream, fields []frame.Field, b contract.Block, c *Client, queryID string) (frame.Stream, error) {
	var specs []spec
	for _, col := range b.Columns {
		if col.Reveal == nil {
			continue
		}
		i := fieldIndex(fields, col.Name)
		if i < 0 {
			continue
		}
		s := spec{index: i, subject: -1, col: col, req: Request{
			Purpose: col.Reveal.Purpose, Column: b.RevealLabel(col), Class: col.Reveal.Class, QueryID: queryID,
			Block: b.Name, Name: col.Name, Protection: col.Reveal.Protection,
		}}
		c.ledger.declare(s.req)
		if col.Reveal.Protection == contract.RevealEncrypt {
			s.subject = fieldIndex(fields, col.Reveal.SubjectColumn)
			if s.subject < 0 {
				return nil, &Error{Column: s.req.Column, permanent: true, msg: fmt.Sprintf("the subject column %q was not read", col.Reveal.SubjectColumn)}
			}
		}
		specs = append(specs, s)
	}
	if len(specs) == 0 {
		return in, nil
	}
	return pipeline(ctx, in, specs, c), nil
}

// pipeline reveals up to c.depth() batches at once and hands them on in the
// order they were read.
//
// One batch at a time left the vaults idle for most of a run: while a batch's
// requests were out, the source was not decoding the next one, and while the
// target encoded it, no request was out at all. Here the source is read ahead
// on its own goroutine and each batch is revealed as soon as it arrives, its
// columns at once (each is a different vault, or the same vault's next
// request), so the client's concurrency, the one bound on requests in flight,
// is what limits the run. Holding a few batches is safe: no producer recycles
// a batch's buffers (frame/ownership.go).
func pipeline(ctx context.Context, in frame.Stream, specs []spec, c *Client) frame.Stream {
	return func(yield func(*frame.Frame, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		type slot struct {
			out  *frame.Frame
			err  error
			done chan struct{}
		}
		queue := make(chan *slot, c.depth())
		read := make(chan struct{})
		go func() {
			defer close(read)
			defer close(queue)
			for f, err := range in {
				s := &slot{done: make(chan struct{})}
				if err != nil {
					s.err = err
					close(s.done)
				} else {
					go func(f *frame.Frame) {
						defer close(s.done)
						s.out, s.err = apply(ctx, f, specs, c)
					}(f)
				}
				select {
				case queue <- s:
				case <-ctx.Done():
					<-s.done
					return
				}
				if err != nil {
					return
				}
				// Stop before pulling another batch once the consumer has
				// left, rather than reading one more and discarding it.
				if ctx.Err() != nil {
					return
				}
			}
		}()
		// However the consumer leaves, the reader goroutine and every reveal
		// in flight have finished before this returns, so the source's
		// cursor is closed by the time the run moves on.
		defer func() {
			cancel()
			for s := range queue {
				<-s.done
			}
			<-read
		}()
		for s := range queue {
			<-s.done
			if s.err != nil {
				yield(nil, s.err)
				return
			}
			if !yield(s.out, nil) {
				return
			}
		}
	}
}

func fieldIndex(fields []frame.Field, name string) int {
	for i, f := range fields {
		if f.Name == name {
			return i
		}
	}
	for i, f := range fields {
		if strings.EqualFold(f.Name, name) {
			return i
		}
	}
	return -1
}

func apply(ctx context.Context, f *frame.Frame, specs []spec, c *Client) (*frame.Frame, error) {
	n := f.NumRows()
	if n == 0 {
		return f, nil
	}
	cols := make([]*frame.Column, f.NumCols())
	for i := range cols {
		cols[i] = f.Col(i)
	}
	// Each revealed column is revealed at once: the requests share the
	// client's bound on what is in flight, and two vaults answer in parallel.
	revealed := make([]*frame.Column, len(specs))
	errs := make([]error, len(specs))
	var wg sync.WaitGroup
	for i, s := range specs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			revealed[i], errs[i] = revealColumn(ctx, f, s, c)
		}()
	}
	wg.Wait()
	for i, s := range specs {
		if errs[i] != nil {
			return nil, errs[i]
		}
		cols[s.index] = revealed[i]
	}
	return frame.NewFromColumns(f.Fields, cols), nil
}

// revealColumn is one revealed column of one batch, as a new column.
func revealColumn(ctx context.Context, f *frame.Frame, s spec, c *Client) (*frame.Column, error) {
	n := f.NumRows()
	src := f.Col(s.index)
	// Only the cells that hold a value are sent; a null or an empty
	// string has nothing to reveal and stays exactly as it was.
	rows := make([]int, 0, n)
	values := make([]string, 0, n)
	var subjects []string
	if s.subject >= 0 {
		subjects = make([]string, 0, n)
	}
	for r := 0; r < n; r++ {
		if src.IsNull(r) {
			continue
		}
		v := src.At(r).String()
		if v == "" {
			continue
		}
		if s.subject >= 0 {
			sv := f.At(r, s.subject)
			subject := ""
			if !sv.Null {
				subject = sv.String()
			}
			if subject == "" {
				return nil, &Error{Column: s.req.Column, permanent: true, msg: fmt.Sprintf(
					"a row has a value but no subject in %q; it cannot be opened under anyone's key",
					s.col.Reveal.SubjectColumn)}
			}
			subjects = append(subjects, s.col.Reveal.SubjectType+":"+subject)
		}
		rows = append(rows, r)
		values = append(values, v)
	}
	var clear []string
	var err error
	switch {
	case len(values) == 0:
	case s.subject >= 0:
		clear, err = c.Decrypt(ctx, s.req, subjects, values)
	default:
		clear, err = c.Detokenize(ctx, s.req, values)
	}
	if err != nil {
		return nil, err
	}
	text := make([]string, n)
	null := make([]bool, n)
	for r := 0; r < n; r++ {
		if src.IsNull(r) {
			null[r] = true
		}
	}
	for k, r := range rows {
		text[r] = clear[k]
	}
	col := frame.NewColumnFor(f.Fields[s.index], n)
	col.AppendText(text, func(i int) bool { return null[i] })
	return col, nil
}
