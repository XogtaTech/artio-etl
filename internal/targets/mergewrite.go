package targets

// A merge's data files, written by the parallel writers.
//
// icefast.go landed an append or an overwrite as files written by N async
// writers and committed by path, once. A merge did not: its rows, and under
// copy-on-write the surviving rows of every file it rewrote, went through
// iceberg-go's single rolling writer. This is the same direct write for the
// merge, in the two encodings:
//
//   - merge-on-read: the merge's rows land as files, then ONE transaction
//     commits the equality delete and then adds the files. The delete is
//     committed before the files because an equality delete applies to data
//     whose sequence number is below its own; adding first would put the new
//     rows under the delete, which then erases exactly what the merge wrote
//     (see mergeOnRead).
//   - copy-on-write: the merge's rows and the rows of the candidate files that
//     are not superseded land as files, and the transaction replaces those
//     candidate files by them. The candidates are the files the key filter may
//     match (Iceberg's own inclusive evaluation of file statistics); a
//     candidate that has no superseded row is rewritten unchanged, which is
//     what iceberg-go's overwrite does too.
//
// Both keep every property the iceberg-go paths carry: the snapshot summary
// properties, the table properties, truncate-first, and the nothing-is-visible-
// until-the-commit atomicity (files not in a snapshot are not in the table; a
// failed write or commit removes them).

import (
	"fmt"
	"regexp"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"context"

	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/sources"
)

// fastMergeCommits counts merges committed by the direct write, for the tests
// that prove it is the path taken.
var fastMergeCommits atomic.Int64

// filePool is a set of file writers that several goroutines feed. A batch goes
// to the next writer in turn; a writer rolls to a new file at the table's
// target size, as in writeFiles.
type filePool struct {
	p    *fastPlan
	ws   []*poolWorker
	next atomic.Uint64
	done atomic.Bool
}

type poolWorker struct {
	mu sync.Mutex
	w  *fileWorker
}

func newFilePool(p *fastPlan, n int) *filePool {
	n = max(n, 1)
	run := uuid.NewString()
	fp := &filePool{p: p, ws: make([]*poolWorker, n)}
	for i := range fp.ws {
		fp.ws[i] = &poolWorker{w: &fileWorker{p: p, id: i, run: run}}
	}
	return fp
}

// write hands a batch to a writer. The batch must not be changed afterwards:
// the file's columns are wrapped around it.
func (fp *filePool) write(b *frame.Frame) error {
	if b == nil || b.NumRows() == 0 {
		return nil
	}
	pw := fp.ws[int(fp.next.Add(1)-1)%len(fp.ws)] // #nosec G115 -- next counts batches handed to this pool, one per call, so it stays far below 2^63 and int() of it is non-negative
	pw.mu.Lock()
	defer pw.mu.Unlock()
	return pw.w.write(b)
}

// finish closes every file and reports them. After a failure the files are
// removed.
func (fp *filePool) finish() (*icebergFiles, error) {
	fp.done.Store(true)
	errs := make([]error, len(fp.ws))
	var wg sync.WaitGroup
	for i, pw := range fp.ws {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pw.mu.Lock()
			defer pw.mu.Unlock()
			errs[i] = pw.w.close()
		}()
	}
	wg.Wait()
	out := &icebergFiles{}
	for _, pw := range fp.ws {
		out.paths = append(out.paths, pw.w.files.paths...)
		out.rows += pw.w.files.rows
		out.bytes += pw.w.files.bytes
	}
	for _, err := range errs {
		if err != nil {
			fp.p.remove(out.paths)
			return nil, fmt.Errorf("WRITE_FAILED: %v", err)
		}
	}
	return out, nil
}

// abort closes and removes what the pool wrote, unless finish already handed
// the files on.
func (fp *filePool) abort() {
	if fp.done.Load() {
		return
	}
	if files, err := fp.finish(); err == nil {
		fp.p.remove(files.paths)
	}
}

// fastMergePlan is the direct write's plan for a merge, or nil when the merge
// takes iceberg-go: the frame does not fit the table as it stands (planFast),
// or a copy-on-write merge has no way to read the files it must rewrite.
func fastMergePlan(ctx context.Context, tbl *icetable.Table, fields []frame.Field, encoding Encoding, spec MergeSpec) *fastPlan {
	plan, ok := planFast(ctx, tbl, fields)
	if !ok {
		return nil
	}
	if encoding == CopyOnWrite && !spec.TruncateFirst && tbl.CurrentSnapshot() != nil {
		if !sources.FastScanSupported(tbl) || !simpleKeys(fields, spec.Keys) {
			return nil
		}
	}
	return plan
}

// simpleKeys reports whether every merge key is of a kind whose equality the
// rewrite's row test and the key filter agree on.
func simpleKeys(fields []frame.Field, keys []string) bool {
	for _, k := range keys {
		ok := false
		for _, f := range fields {
			if f.Name == k {
				ok = f.Kind == frame.KindInt || f.Kind == frame.KindString || f.Kind == frame.KindBool
			}
		}
		if !ok {
			return false
		}
	}
	return len(keys) > 0
}

// commitMergeFast finishes a merge whose new rows are already in the pool:
// under copy-on-write it first writes the surviving rows of the candidate
// files into the pool, then it commits everything in one transaction.
func commitMergeFast(ctx context.Context, tbl *icetable.Table, plan *fastPlan, pool *filePool, encoding Encoding, supersede *frame.Frame, spec MergeSpec, res *MergeResult) error {
	defer pool.abort()

	var old []string
	if encoding == CopyOnWrite && !spec.TruncateFirst && tbl.CurrentSnapshot() != nil && supersede.NumRows() > 0 {
		endRW := stage("cow rewrite of matched files")
		var err error
		if old, err = rewriteSurvivors(ctx, tbl, supersede, spec, pool); err != nil {
			return err
		}
		endRW("files", len(old))
	}

	// MoR: the equality delete's own file is small (the keys) and goes through
	// iceberg-go's delete writer, below.
	endData := stage("data-file close")
	files, err := pool.finish()
	if err != nil {
		return err
	}
	endData("files", len(files.paths), "bytes", files.bytes)
	fail := func(err error) error {
		plan.remove(files.paths)
		return err
	}

	txn := tbl.NewTransaction()
	if spec.TruncateFirst {
		if err := txn.Delete(ctx, iceberg.AlwaysTrue{}, spec.SnapshotProps); err != nil {
			return fail(fmt.Errorf("WRITE_FAILED: truncate: %v", err))
		}
	}

	switch encoding {
	case MergeOnRead:
		deleteKeys, err := spec.mergeOnReadDeleteKeys()
		if err != nil {
			return fail(err)
		}
		fieldIDs, err := equalityFieldIDs(tbl, deleteKeys)
		if err != nil {
			return fail(err)
		}
		if supersede.NumRows() > 0 {
			keyRec, err := keyRecord(supersede, spec, deleteKeys)
			if err != nil {
				return fail(err)
			}
			defer keyRec.Release()
			endEq := stage("mor equality-delete write")
			deletes, err := txn.WriteEqualityDeletes(ctx, fieldIDs, oneBatch(keyRec))
			if err != nil {
				return fail(fmt.Errorf("WRITE_FAILED: equality deletes: %v", err))
			}
			endEq()
			res.DeleteFiles = len(deletes)
			// Committed before the files are added: see the package comment.
			if len(deletes) > 0 {
				if err := txn.NewRowDelta(spec.SnapshotProps).AddDeletes(deletes...).Commit(ctx); err != nil {
					return fail(fmt.Errorf("WRITE_FAILED: row delta: %v", err))
				}
			}
		}
		if err := txn.AddDataFilesByPath(ctx, files.paths, spec.SnapshotProps, true); err != nil {
			return fail(fmt.Errorf("WRITE_FAILED: %v", err))
		}
	default:
		if len(old) > 0 {
			err = txn.ReplaceDataFilesByPath(ctx, old, files.paths, spec.SnapshotProps)
		} else {
			err = txn.AddDataFilesByPath(ctx, files.paths, spec.SnapshotProps, true)
		}
		if err != nil {
			return fail(fmt.Errorf("WRITE_FAILED: copy-on-write overwrite: %v", err))
		}
	}
	if len(spec.TableProps) > 0 {
		if err := txn.SetProperties(spec.TableProps); err != nil {
			return fail(fmt.Errorf("WRITE_FAILED: %v", err))
		}
	}
	endC := stage("commit")
	if _, err := txn.Commit(ctx); err != nil {
		return fail(fmt.Errorf("WRITE_FAILED: %v", err))
	}
	endC()
	fastMergeCommits.Add(1)
	return nil
}

// rewriteSurvivors writes into the pool every row of the candidate files that
// the merge does not supersede, and returns those files' paths: the commit
// replaces them.
func rewriteSurvivors(ctx context.Context, tbl *icetable.Table, supersede *frame.Frame, spec MergeSpec, pool *filePool) ([]string, error) {
	filter, err := keyFilter(supersede, spec)
	if err != nil {
		return nil, err
	}
	if _, none := filter.(iceberg.AlwaysFalse); none {
		return nil, nil
	}
	rows, ok, err := sources.OpenFiles(ctx, tbl, filter)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("WRITE_FAILED: copy-on-write: the table's files cannot be read for a rewrite")
	}
	if len(rows.Files) == 0 {
		return nil, nil
	}
	drop, err := newSuperseded(supersede, spec)
	if err != nil {
		return nil, err
	}
	for b, err := range rows.Batches {
		if err != nil {
			return nil, err
		}
		kept, err := drop.survivors(b)
		if err != nil {
			return nil, err
		}
		if err := pool.write(kept); err != nil {
			return nil, fmt.Errorf("WRITE_FAILED: %v", err)
		}
	}
	return rows.Files, nil
}

// superseded tests whether a row of the table is one the merge replaces: its
// key is among the superseded keys, and, in a historized table, it is the open
// version. It is the row-level meaning of keyFilter.
type superseded struct {
	spec    MergeSpec
	ints    map[int64]struct{} // a single integer key
	sigs    map[string]struct{}
	keys    []string
	oneInt  bool
	openCol string // the current flag, or the end date when there is no flag
	flag    bool
}

func newSuperseded(sup *frame.Frame, spec MergeSpec) (*superseded, error) {
	s := &superseded{spec: spec, keys: spec.Keys}
	idx := make([]int, len(spec.Keys))
	for i, k := range spec.Keys {
		if idx[i] = indexOfField(sup, k); idx[i] < 0 {
			return nil, fmt.Errorf("UNKNOWN_KEY_COLUMN: %q is not a column of the rows being superseded", k)
		}
	}
	if len(idx) == 1 && sup.Fields[idx[0]].Kind == frame.KindInt {
		s.oneInt = true
		s.ints = make(map[int64]struct{}, sup.NumRows())
		c := sup.Col(idx[0])
		for r := 0; r < sup.NumRows(); r++ {
			if v, ok := c.Packed(r); ok {
				s.ints[v] = struct{}{}
			}
		}
	} else {
		s.sigs = make(map[string]struct{}, sup.NumRows())
		for r := 0; r < sup.NumRows(); r++ {
			if sig, ok := rowKey(sup, spec.Keys, r); ok {
				s.sigs[sig] = struct{}{}
			}
		}
	}
	if spec.Retention == RetainHistory && spec.History != nil {
		if spec.History.CurrentFlag != "" {
			s.openCol, s.flag = spec.History.CurrentFlag, true
		} else {
			s.openCol = spec.History.EffectiveTo
		}
	}
	return s, nil
}

// survivors is b without its superseded rows: b itself when none is, nil when
// every row is.
func (s *superseded) survivors(b *frame.Frame) (*frame.Frame, error) {
	n := b.NumRows()
	open := -1
	if s.openCol != "" {
		if open = indexOfField(b, s.openCol); open < 0 {
			return nil, fmt.Errorf("UNKNOWN_COLUMN: the table has no column %q", s.openCol)
		}
	}
	var keyCol *frame.Column
	if s.oneInt {
		j := indexOfField(b, s.keys[0])
		if j < 0 {
			return nil, fmt.Errorf("UNKNOWN_KEY_COLUMN: %q is not a column of the table", s.keys[0])
		}
		keyCol = b.Col(j)
	}
	keep := make([]int32, 0, n)
	for r := 0; r < n; r++ {
		if open >= 0 {
			c := b.Col(open)
			isOpen := false
			if s.flag {
				v := c.At(r)
				isOpen = !v.Null && v.B
			} else {
				isOpen = c.IsNull(r)
			}
			if !isOpen {
				keep = append(keep, int32(r))
				continue
			}
		}
		var match bool
		if s.oneInt {
			v, ok := keyCol.Packed(r)
			if ok {
				_, match = s.ints[v]
			}
		} else if sig, ok := rowKey(b, s.keys, r); ok {
			_, match = s.sigs[sig]
		}
		if !match {
			keep = append(keep, int32(r))
		}
	}
	switch len(keep) {
	case n:
		return b, nil
	case 0:
		return nil, nil
	}
	parts := make([][]frame.GatherPart, b.NumCols())
	for c := range parts {
		parts[c] = []frame.GatherPart{{Src: b.Col(c), Idx: keep}}
	}
	return frame.Gather(b.Fields, parts, 1), nil
}

// simpleName reports whether a column name can be written into a predicate
// as it is.
var simpleName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// openRowText is the open-row predicate as the engine's own predicate
// language writes it, for the fast reader to evaluate, and false when the
// merge has no open row or the column cannot be named plainly.
func (s MergeSpec) openRowText() (string, bool) {
	if s.Retention != RetainHistory || s.History == nil {
		return "", false
	}
	if c := s.History.CurrentFlag; c != "" {
		return c + " = true", simpleName.MatchString(c)
	}
	c := s.History.EffectiveTo
	return c + " IS NULL", simpleName.MatchString(c)
}

// scanOpenRows walks the open rows a merge may supersede, a batch at a time:
// through the fast reader when the table allows it, iceberg-go otherwise.
// plan prunes files either way; rows are selected by the open-row predicate.
func scanOpenRows(ctx context.Context, tbl *icetable.Table, plan iceberg.BooleanExpression, spec MergeSpec, each func(*frame.Frame) error) error {
	if tbl.CurrentSnapshot() == nil {
		return nil
	}
	if text, ok := spec.openRowText(); ok {
		rows, fast, err := sources.OpenRows(ctx, tbl, plan, []string{text})
		if err != nil {
			return err
		}
		if fast {
			for b, err := range rows.Batches {
				if err != nil {
					return err
				}
				if b.NumRows() == 0 {
					continue
				}
				if err := each(b); err != nil {
					return err
				}
			}
			return nil
		}
	}
	return sources.ScanTableBatches(ctx, tbl, plan, each)
}
