package sources

// Reading an Iceberg table the merge is about to write to, through the same
// row-group reader a source read uses (iceberg_fast.go) instead of iceberg-go's
// one-goroutine-per-file scan. Two reads, both of an already-opened table:
//
//   - OpenRows: the rows a text predicate selects, planned with an Iceberg
//     expression (manifests and file statistics prune), evaluated by the
//     engine's own predicates on the worker that decoded the batch. A merge's
//     "every open row" is this read.
//   - OpenFiles: every row of the data files an Iceberg expression may match,
//     unfiltered, with the paths of those files. A copy-on-write merge rewrites
//     those files minus the rows it supersedes, and has to say which files it
//     read so the commit can replace exactly them.
//
// Both report ok=false when the fast reader does not take the table (switched
// off, or a type it does not decode); the caller then uses iceberg-go.

import (
	"context"
	"fmt"
	"sort"

	"github.com/xogtatech/artio-ingest/third_party/iceberg-go"
	icetable "github.com/xogtatech/artio-ingest/third_party/iceberg-go/table"

	"github.com/xogtatech/artio-etl/internal/frame"
)

// TableRows is a fast read of an Iceberg table's rows.
type TableRows struct {
	Fields  []frame.Field
	Files   []string // the data files read, by path
	Batches frame.Stream
}

// FastScanSupported reports whether the fast reader takes this table's columns.
func FastScanSupported(tbl *icetable.Table) bool {
	s, err := newFastScan(tbl, tbl.Scan(), nil, ReadOptions{Ctx: context.Background()})
	return err == nil && s != nil
}

// OpenRows is the rows of tbl that satisfy every predicate in filters (text, as
// a block filter is written), planned with plan, which may be nil.
func OpenRows(ctx context.Context, tbl *icetable.Table, plan iceberg.BooleanExpression, filters []string) (*TableRows, bool, error) {
	var options []icetable.ScanOption
	if plan != nil {
		options = append(options, icetable.WithRowFilter(plan))
	}
	scan := tbl.Scan(options...)
	fast, err := newFastScan(tbl, scan, nil, ReadOptions{Ctx: ctx, Filters: filters})
	if err != nil || fast == nil {
		return nil, false, err
	}
	return finishRows(ctx, fast)
}

// OpenFiles is every row of the data files plan may match.
func OpenFiles(ctx context.Context, tbl *icetable.Table, plan iceberg.BooleanExpression) (*TableRows, bool, error) {
	// The scan that reads carries no row filter: a task that iceberg-go has
	// to read for the reader would otherwise keep only the rows the filter
	// matches, which is the opposite of what a rewrite wants. The files come
	// from a second, filtered plan.
	fast, err := newFastScan(tbl, tbl.Scan(), nil, ReadOptions{Ctx: ctx})
	if err != nil || fast == nil {
		return nil, false, err
	}
	tasks, err := PlanWholeFiles(ctx, tbl.Scan(icetable.WithRowFilter(plan)))
	if err != nil {
		return nil, false, fmt.Errorf("READ_FAILED: %v", err)
	}
	fast.tasks = tasks
	sort.SliceStable(fast.tasks, func(i, j int) bool { return fast.tasks[i].File.FilePath() < fast.tasks[j].File.FilePath() })
	return finishRows(ctx, fast)
}

func finishRows(ctx context.Context, fast *fastScan) (*TableRows, bool, error) {
	fields, err := fieldsFromArrowSchema(fast.want)
	if err != nil {
		return nil, false, err
	}
	fast.fields = fields
	if fast.index, err = filterIndex(fields, nil, fast.exprs); err != nil {
		return nil, false, err
	}
	files := make([]string, len(fast.tasks))
	for i, t := range fast.tasks {
		files[i] = t.File.FilePath()
	}
	return &TableRows{Fields: fields, Files: files, Batches: fast.stream(ctx)}, true, nil
}

// PlanWholeFiles is scan.PlanFiles with one task per data file.
//
// iceberg-go cuts a Parquet file larger than read.split.target-size (128 MiB)
// into byte-range tasks, one per run of row groups, all naming the same file.
// A reader that opens the file itself (the fast path here, which takes a task
// with Start 0 to mean the whole file) reads it once per task and returns its
// leading row groups again, and a caller that lists the plan's paths (a
// copy-on-write replace) names the same path twice. Both are wrong for this
// engine, which splits a file into row-group units itself. The ranges of a
// file are merged back into the whole file: the first task, widened to the
// file's size. Everything else a task carries (its deletes, its residual) is
// the same on every range of a file.
func PlanWholeFiles(ctx context.Context, scan *icetable.Scan) ([]icetable.FileScanTask, error) {
	tasks, err := scan.PlanFiles(ctx)
	if err != nil {
		return nil, err
	}
	return wholeFileTasks(tasks), nil
}

func wholeFileTasks(tasks []icetable.FileScanTask) []icetable.FileScanTask {
	first := make(map[string]int, len(tasks))
	split := map[string]bool{}
	out := make([]icetable.FileScanTask, 0, len(tasks))
	for _, t := range tasks {
		p := t.File.FilePath()
		if i, ok := first[p]; ok {
			split[p] = true
			if t.Start < out[i].Start {
				out[i] = t
			}
			continue
		}
		first[p] = len(out)
		out = append(out, t)
	}
	for i := range out {
		if p := out[i].File.FilePath(); split[p] {
			out[i].Start, out[i].Length = 0, out[i].File.FileSizeBytes()
		}
	}
	return out
}
