package sources

// An EBCDIC file source: a mainframe file read in process through its copybook.
//
//	{"kind": "file", "connection": "mainframe_landing", "format": "ebcdic",
//	 "path": "txn.dat", "layout": {"kind": "copybook", "ref": "layouts/txn.cpy"}}
//
// The PySpark engine reads this through Cobrix; this reads it through
// mainframeconv, the converter the estate's extract tool already runs (it
// absorbed artio-decode's packages), and
// hands its columns straight to the frame without a Parquet file in between.
//
// What the contract fixes, and where this follows the PySpark engine
// (pyspark/engine/src/etl_engine/sources/cobrix.py, files.py, options.py):
//
//   - The file is connection base + path. The base is the connection's
//     basePath, or its url (a file:// URL or a plain directory). A path may
//     not be absolute or contain "..": the base is the boundary of what a
//     connection may read.
//   - The layout ref is a repo path. The PySpark engine takes the bytes the
//     fetcher read at the pinned commit; here the ref is looked for under the
//     directory of the document and each of its parents (contract.Source
//     .Origin), then under the working directory and its parents.
//   - Code page, record framing and length come from the source's `options`,
//     under Cobrix's own names and nowhere else: ebcdic_code_page,
//     record_format (F, V, VB), record_length, is_rdw_big_endian,
//     rdw_adjustment, string_trimming_policy. Any other option is refused, as
//     the PySpark engine's audited set refuses it. Defaults are Cobrix's as
//     the PySpark engine pins them: code page cp037, fixed records, the
//     length from the copybook, a big-endian RDW, trimming both ends.
//   - Cobrix names a column after its copybook field, upper-cased with "-"
//     as "_" (TXN-ID is TXN_ID), and the PySpark engine compares the declared
//     name to that exactly. Here the declared name is matched to the field
//     without regard to case, so TXN_ID, txn_id and TXN-ID all find it, and the
//     frame column keeps the declared spelling.
//   - A declared column the copybook does not have is COLUMN_NOT_FOUND. A
//     copybook field nobody declared is read and dropped. FILLER is never a
//     column.
//
// A record that does not decode stops the run (READ_FAILED, naming the
// record). artio-decode can skip such a record and count it, but the PySpark
// engine's audited option set does not include on_record_error, so a document
// cannot ask for it here either: on_record_error stays refused. Skipping is
// instead a run-level choice of the caller (ReadOptions.Skip, runner
// Options.SkipBadRecords, the CLI's --skip-bad-records), outside the document,
// and the count lands on the run result (SkipLog). Only a record that fails to
// decode is skipped; a framing error (a partial record, an unreadable RDW)
// still fails the run, as artio-decode's own skip does.
//
// How it decodes. Fixed-width records of a flat layout take
// parquetw.FlatPlan.DecodeBlock, artio-decode's column-at-a-time decoder: a
// block of whole records in, typed Arrow columns out, no Parquet involved.
// Anything that path declines (an invalid digit in a block, a variable-length
// framing, a layout it does not cover) goes through artio-decode's
// record-at-a-time writer with a Transform hook that captures each batch it
// would have written and writes zero rows to a discarded sink instead. That
// fallback does the same decoding and error rules, but pays for the Arrow
// builders; it is not the fast path.
//
// Blocks are decoded by several goroutines and delivered in file order, so a
// downstream operator sees the records as they are in the file whatever the
// worker count.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/xogtatech/mainframeconv/config"
	"github.com/xogtatech/mainframeconv/parquetw"
	// The fast Snappy encoder artio-decode's writer always registered, so
	// every Parquet file this binary writes keeps the bytes it had.
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/encoding"
	"github.com/xogtatech/gomainframe/reader"
	_ "github.com/xogtatech/mainframeconv/parquetw/fastsnappy"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/decimal"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/predicate"
)

// ebcdicOptions are the reader options an ebcdic source may set: Cobrix's own
// names, the set pyspark/engine/src/etl_engine/sources/options.py allows.
var ebcdicOptions = map[string]bool{
	"ebcdic_code_page": true, "is_rdw_big_endian": true, "rdw_adjustment": true,
	"record_format": true, "record_length": true, "string_trimming_policy": true,
}

// SkipLog is the caller's request to skip records that do not decode, and
// where the count comes back. The zero value of the policy fields (Max 0,
// MaxFraction 0) is not a request: skipping needs an explicit bound, since an
// unbounded skip would load a mostly-bad file without complaint. Set Max to
// fail once more than that many records have been skipped, MaxFraction to fail
// when skipped records exceed that fraction of all records (checked at the end
// of the file, because the total is not known before), or both.
type SkipLog struct {
	Max         int64
	MaxFraction float64

	mu      sync.Mutex
	count   int64
	first   int64
	reason  string
	records int64
}

// Enabled says a bound was given, which is what turns skipping on.
func (l *SkipLog) Enabled() bool { return l != nil && (l.Max > 0 || l.MaxFraction > 0) }

// Count is how many records were skipped.
func (l *SkipLog) Count() int64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.count
}

// First is the 1-based number of the first skipped record and why it failed.
func (l *SkipLog) First() (int64, string) {
	if l == nil {
		return 0, ""
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.first, l.reason
}

// blockSkips is what one decoded block skipped, in record order.
type blockSkips struct {
	n      int64
	first  int64
	reason string
}

// add folds a block's skips into the log (blocks arrive in file order) and
// says whether the count bound is now exceeded.
func (l *SkipLog) add(b blockSkips, blockRecords int) (exceeded bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.records += int64(blockRecords)
	if b.n > 0 {
		if l.count == 0 {
			l.first, l.reason = b.first, b.reason
		}
		l.count += b.n
	}
	return l.Max > 0 && l.count > l.Max
}

// overFraction says the skipped share of every record read is past the bound.
func (l *SkipLog) overFraction() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.MaxFraction > 0 && l.records > 0 && float64(l.count)/float64(l.records) > l.MaxFraction
}

// ebcdicBlockRows is how many records one decode block holds.
const ebcdicBlockRows = 8192

// CheckFileSource says why a file source cannot be read by this engine, or
// nil. The runner's capability check calls it before a single row is read.
func CheckFileSource(src contract.Source) error {
	if src.Format != "ebcdic" {
		return fmt.Errorf("file format %q (this engine reads \"ebcdic\" files)", src.Format)
	}
	if src.FileLayout == nil || src.FileLayout.Kind != "copybook" {
		kind := "none"
		if src.FileLayout != nil {
			kind = src.FileLayout.Kind
		}
		return fmt.Errorf("layout kind %q for an ebcdic file (this engine reads layout kind \"copybook\")", kind)
	}
	for k := range src.Options {
		if !ebcdicOptions[k] {
			return fmt.Errorf("ebcdic reader option %q (allowed: %s)", k, strings.Join(sortedKeys(ebcdicOptions), ", "))
		}
	}
	return nil
}

func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// ebcdicPlan is everything fixed before the first byte is read.
type ebcdicPlan struct {
	root   *copybook.Node
	schema *arrow.Schema
	dec    *encoding.Decoder
	mixed  *encoding.MixedDecoder
	bhv    parquetw.Behaviour
	// warnings are mainframeconv's own: the reader settings it allows but
	// does not keep silent (config.Config.Warnings).
	warnings []string
	rcfg     reader.Config
	flat     *parquetw.FlatPlan // nil: every block goes through the record writer
	recLen   int
	fixed    bool

	skip *SkipLog // nil: a bad record fails the run

	pick   []int // for each frame field, the copybook column it reads
	fields []frame.Field
	path   string
}

func openEBCDIC(src contract.Source, cols []contract.Column, conns *contract.Connections, opt ReadOptions) (*Streamed, error) {
	if err := CheckFileSource(src); err != nil {
		return nil, fmt.Errorf("UNSUPPORTED_FEATURE: %v", err)
	}
	if conns == nil {
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: no connection named %q", src.Connection)
	}
	conn, ok := conns.Connections[src.Connection]
	if !ok {
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: no connection named %q", src.Connection)
	}
	path, err := fileLocation(conn, src.Path)
	if err != nil {
		return nil, err
	}
	cpyPath, err := findLayout(src.Origin, src.FileLayout.Ref)
	if err != nil {
		return nil, err
	}
	cpy, err := os.ReadFile(cpyPath) // #nosec G304 -- the copybook the contract's fileLayout.ref names, which the operator authors; findLayout refuses an absolute ref and any '..' segment
	if err != nil {
		return nil, fmt.Errorf("SOURCE_SCHEMA_MISMATCH: layout %q: %v", src.FileLayout.Ref, err)
	}
	p, err := planEBCDIC(src, string(cpy), cols)
	if err != nil {
		return nil, err
	}
	p.path = path
	if opt.Skip.Enabled() {
		p.skip = opt.Skip
	}
	f, err := os.Open(path) // #nosec G304 -- the contract's source file (its connection's location plus path), which the operator authors; reading it is what the source is for
	if err != nil {
		return nil, fmt.Errorf("CONNECTION_UNAVAILABLE: %s: %v", filepath.Base(path), errors.Unwrap(err))
	}
	f.Close()

	workers := opt.Readers
	if workers < 1 {
		workers = min(runtime.GOMAXPROCS(0), 4)
	}
	rows := ebcdicBlockRows
	if opt.BatchRows > 0 {
		rows = opt.BatchRows
	}
	var residual []*predicate.Expr
	for i, text := range opt.Filters {
		e, err := predicate.Compile(text)
		if err != nil {
			return nil, fmt.Errorf("READ_FAILED: filter %d (%q): %v", i+1, text, err)
		}
		residual = append(residual, e.ConjunctExprs()...)
	}
	return &Streamed{
		Fields:   p.fields,
		Dataset:  Dataset{Namespace: "file", Name: filepath.ToSlash(path)},
		Batches:  p.stream(opt.Ctx, workers, rows),
		Skips:    p.skip,
		Residual: residual,
		Warnings: p.warnings,
	}, nil
}

// fileLocation is the connection's base joined to the declared path, the way
// the PySpark engine's resolve_location joins them.
func fileLocation(conn contract.Connection, rel string) (string, error) {
	if strings.TrimSpace(rel) == "" {
		return "", fmt.Errorf("MISSING_PATH: a file source needs a path")
	}
	if filepath.IsAbs(rel) || strings.HasPrefix(rel, "/") || strings.Contains(rel, "://") {
		return "", fmt.Errorf("UNSUPPORTED_SOURCE_COMBINATION: a source path is relative to its connection, not absolute (%q)", rel)
	}
	for _, seg := range strings.FieldsFunc(rel, func(r rune) bool { return r == '/' || r == '\\' }) {
		if seg == ".." {
			return "", fmt.Errorf("UNSUPPORTED_SOURCE_COMBINATION: a source path may not contain '..' traversal segments (%q)", rel)
		}
	}
	base := conn.BasePath
	if base == "" {
		base = conn.URL
	}
	if strings.Contains(base, "://") || strings.HasPrefix(base, "file:") {
		u, err := url.Parse(base)
		if err != nil || u.Scheme != "file" {
			return "", fmt.Errorf("CONNECTION_UNAVAILABLE: this engine reads ebcdic files from a local directory (a file:// url or a path), not %q", strings.SplitN(base, "://", 2)[0]+"://")
		}
		base = fileURLPath(u, runtime.GOOS)
	}
	return filepath.Join(filepath.FromSlash(base), filepath.FromSlash(rel)), nil
}

// fileURLPath is the local path a file URL names. On Windows the URL of
// C:\data is file:///C:/data, whose path is /C:/data: the leading slash goes,
// or the path joins to \C:\data, which Windows refuses. A host other than
// localhost is a UNC share there (file://server/share is \\server\share).
func fileURLPath(u *url.URL, goos string) string {
	p := u.Path
	if goos != "windows" {
		return p
	}
	if h := u.Host; h != "" && !strings.EqualFold(h, "localhost") {
		return `\\` + h + strings.ReplaceAll(p, "/", `\`)
	}
	if len(p) >= 3 && p[0] == '/' && p[2] == ':' {
		p = p[1:]
	}
	return p
}

// findLayout resolves a layout ref, a repo path, to a file: under the
// document's directory and each parent of it, then under the working directory
// and each parent of it.
func findLayout(origin, ref string) (string, error) {
	if filepath.IsAbs(ref) || strings.HasPrefix(ref, "/") {
		return "", fmt.Errorf("SOURCE_SCHEMA_MISMATCH: layout ref %q is a repo path, not an absolute one", ref)
	}
	for _, seg := range strings.Split(filepath.ToSlash(ref), "/") {
		if seg == ".." {
			return "", fmt.Errorf("SOURCE_SCHEMA_MISMATCH: layout ref %q may not contain '..'", ref)
		}
	}
	var starts []string
	if origin != "" {
		starts = append(starts, origin)
	}
	if wd, err := os.Getwd(); err == nil {
		starts = append(starts, wd)
	}
	for _, dir := range starts {
		for {
			cand := filepath.Join(dir, filepath.FromSlash(ref))
			if st, err := os.Stat(cand); err == nil && !st.IsDir() {
				return cand, nil
			}
			up := filepath.Dir(dir)
			if up == dir {
				break
			}
			dir = up
		}
	}
	return "", fmt.Errorf("SOURCE_SCHEMA_MISMATCH: layout %q was not found under the document's directory or the working directory", ref)
}

func planEBCDIC(src contract.Source, copybookText string, cols []contract.Column) (*ebcdicPlan, error) {
	opts := map[string]string{}
	for k, v := range src.Options {
		switch t := v.(type) {
		case bool:
			opts[k] = strconv.FormatBool(t)
		case float64:
			opts[k] = strconv.FormatFloat(t, 'f', -1, 64)
		default:
			opts[k] = fmt.Sprint(v)
		}
	}
	cfg, err := config.FromOptions(opts)
	if err != nil {
		return nil, fmt.Errorf("UNSUPPORTED_READER_OPTION: %v", err)
	}
	if cfg.RecordFormat == config.FormatASCIIText {
		return nil, fmt.Errorf("UNSUPPORTED_FEATURE: record_format D (text records) for an ebcdic file")
	}
	// The PySpark engine refuses an RDW option against fixed-length records
	// (Cobrix would call it redundant); so does this.
	if cfg.RecordFormat == config.FormatFixed {
		for _, k := range []string{"is_rdw_big_endian", "rdw_adjustment"} {
			if _, set := opts[k]; set {
				return nil, fmt.Errorf("UNSUPPORTED_READER_OPTION: option %q describes a record descriptor word, which only exists when record_format is V or VB", k)
			}
		}
	}

	root, err := copybook.Parse(copybookText)
	if err != nil {
		return nil, fmt.Errorf("SOURCE_SCHEMA_MISMATCH: layout %q: %v", src.FileLayout.Ref, err)
	}
	if err := copybook.Layout(root); err != nil {
		return nil, fmt.Errorf("SOURCE_SCHEMA_MISMATCH: layout %q: %v", src.FileLayout.Ref, err)
	}
	p := &ebcdicPlan{root: root, fixed: cfg.RecordFormat == config.FormatFixed, warnings: cfg.Warnings()}
	p.bhv = parquetw.Behaviour{
		StrictDecimal: cfg.StrictIntegralPrecision, DisplayString: cfg.DisplayPicAlwaysString,
		ODOUseMaxSize: !cfg.VariableSizeOccurs,
	}
	p.schema = parquetw.BuildSchema(root, p.bhv.StrictDecimal, p.bhv.DisplayString)

	switch cfg.RecordFormat {
	case config.FormatFixed:
		p.rcfg.Format = reader.Fixed
	case config.FormatRDW:
		p.rcfg.Format = reader.VariableRDW
	case config.FormatBDW:
		p.rcfg.Format = reader.VariableBlockedBDW
	}
	p.recLen = cfg.RecordLength
	if p.fixed && p.recLen == 0 {
		p.recLen = root.RecordLength()
	}
	p.rcfg.RecordLength = p.recLen
	p.rcfg.RDWBigEndian, p.rcfg.BDWBigEndian = cfg.IsRDWBigEndian, cfg.IsBDWBigEndian
	p.rcfg.RDWAdjustment, p.rcfg.BDWAdjustment = cfg.RDWAdjustment, cfg.BDWAdjustment
	p.rcfg.RDWPartOfRecordLength = cfg.IsRDWPartOfRecordLength

	policy := encoding.TrimBoth
	switch cfg.StringTrimming {
	case config.TrimNone:
		policy = encoding.TrimNone
	case config.TrimLeft:
		policy = encoding.TrimLeft
	case config.TrimRight:
		policy = encoding.TrimRight
	case config.TrimKeepAll:
		policy = encoding.TrimKeepAll
	}
	p.dec, p.mixed, err = encoding.BuildDecoders(cfg.EBCDICCodePage, policy)
	if err != nil {
		return nil, fmt.Errorf("UNSUPPORTED_READER_OPTION: ebcdic_code_page: %v", err)
	}
	if strings.EqualFold(cfg.OnRecordError, "skip") {
		return nil, fmt.Errorf("UNSUPPORTED_FEATURE: on_record_error=skip (a skipped record would be uncounted on the run result)")
	}

	if p.fixed && p.recLen > 0 && parquetw.FlatEligible(root, p.bhv, p.mixed != nil) {
		if raw, _, err := encoding.BuildDecoders(cfg.EBCDICCodePage, encoding.TrimNone); err == nil {
			if fp, ok := parquetw.NewFlatPlan(root, p.dec, raw, policy, p.bhv, p.recLen); ok {
				p.flat = fp
			}
		}
	}

	// Declared columns against the copybook's fields, without regard to case
	// or the "-"/"_" difference.
	byName := map[string]int{}
	for i, f := range p.schema.Fields() {
		byName[strings.ToLower(f.Name)] = i
	}
	if len(cols) == 0 {
		return nil, fmt.Errorf("NO_COLUMNS: an ebcdic source declares the columns it reads")
	}
	for _, c := range cols {
		i, ok := byName[strings.ToLower(strings.ReplaceAll(c.Name, "-", "_"))]
		if !ok {
			return nil, fmt.Errorf("COLUMN_NOT_FOUND: layout %q has no field %q", src.FileLayout.Ref, c.Name)
		}
		at := p.schema.Field(i).Type
		kind, prec, scale, err := frame.TypeFromContract(c.Type)
		if err != nil {
			return nil, fmt.Errorf("column %q: %w", c.Name, err)
		}
		if err := compatibleEBCDIC(c, at, kind); err != nil {
			return nil, err
		}
		if kind == frame.KindDecimal {
			if prec > decimal.MaxPrecision {
				return nil, fmt.Errorf("column %q is decimal(%d,%d): this engine carries %d significant digits exactly",
					c.Name, prec, scale, decimal.MaxPrecision)
			}
			p.fields = append(p.fields, frame.DecimalField(c.Name, prec, scale))
		} else {
			p.fields = append(p.fields, frame.Field{Name: c.Name, Kind: kind})
		}
		p.pick = append(p.pick, i)
	}
	return p, nil
}

// compatibleEBCDIC says whether the declared type can be made from what the
// copybook field decodes to. Anything else is the document's cast to write.
func compatibleEBCDIC(c contract.Column, at arrow.DataType, want frame.Kind) error {
	ok := false
	switch at.ID() {
	case arrow.INT32, arrow.INT64:
		ok = want == frame.KindInt || want == frame.KindFloat || want == frame.KindString || want == frame.KindDecimal
	case arrow.DECIMAL128:
		ok = want == frame.KindDecimal || want == frame.KindFloat
	case arrow.STRING:
		ok = want == frame.KindString
	case arrow.FLOAT32, arrow.FLOAT64:
		ok = want == frame.KindFloat
	}
	if !ok {
		return fmt.Errorf("UNSUPPORTED_FEATURE: column %q is declared %s but its copybook field decodes to %s; "+
			"declare the field's own type and cast it in the block", c.Name, c.Type, at)
	}
	return nil
}

// ebcdicJob is one block of records, in file order.
type ebcdicJob struct {
	buf   []byte   // fixed: n records back to back
	recs  [][]byte // variable: n records
	n     int
	first int64 // index of the block's first record
	res   chan ebcdicResult
}

type ebcdicResult struct {
	f     *frame.Frame
	err   error
	skips blockSkips
	recs  int // records the block held, skipped ones included
}

func (p *ebcdicPlan) stream(parent context.Context, workers, rows int) frame.Stream {
	if parent == nil {
		parent = context.Background()
	}
	return func(yield func(*frame.Frame, error) bool) {
		ctx, cancel := context.WithCancel(parent)
		in, err := os.Open(p.path) // #nosec G703 -- p.path is the contract's source file, which the operator authors; reading it is what the source is for
		if err != nil {
			yield(nil, fmt.Errorf("CONNECTION_UNAVAILABLE: %s: %v", filepath.Base(p.path), errors.Unwrap(err)))
			cancel()
			return
		}
		jobs := make(chan *ebcdicJob, workers)
		order := make(chan *ebcdicJob, workers*2)
		var wg sync.WaitGroup
		defer func() {
			cancel()
			wg.Wait()
			in.Close()
		}()

		wg.Add(1)
		go func() {
			defer wg.Done()
			defer close(order)
			defer close(jobs)
			p.produce(ctx, in, rows, jobs, order)
		}()
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				var sc parquetw.Scratch
				for j := range jobs {
					f, sk, err := p.decode(j, &sc)
					j.res <- ebcdicResult{f: f, err: err, skips: sk, recs: j.n}
				}
			}()
		}

		for j := range order {
			select {
			case r := <-j.res:
				if r.err != nil {
					yield(nil, r.err)
					return
				}
				// Blocks arrive here in file order, so the bound trips on the
				// same record whatever the worker count.
				if p.skip != nil && p.skip.add(r.skips, r.recs) {
					yield(nil, fmt.Errorf("READ_FAILED: %s: %d records failed to decode, more than the %d allowed to skip (first: record %d: %s)",
						filepath.Base(p.path), p.skip.Count(), p.skip.Max, p.skip.first, p.skip.reason))
					return
				}
				if !yield(r.f, nil) {
					return
				}
			case <-ctx.Done():
				yield(nil, fmt.Errorf("READ_FAILED: %v", ctx.Err()))
				return
			}
		}
		// The share of bad records is only known once every record has been
		// counted, so this bound can fail a run after earlier blocks flowed on.
		if p.skip != nil && p.skip.overFraction() {
			yield(nil, fmt.Errorf("READ_FAILED: %s: %d of %d records failed to decode, more than the %g share allowed to skip (first: record %d: %s)",
				filepath.Base(p.path), p.skip.Count(), p.skip.records, p.skip.MaxFraction, p.skip.first, p.skip.reason))
		}
	}
}

// produce reads the file a block at a time and queues each block twice: for a
// worker to decode, and, in the same order, for the consumer to wait on.
func (p *ebcdicPlan) produce(ctx context.Context, in *os.File, rows int, jobs, order chan<- *ebcdicJob) {
	emit := func(j *ebcdicJob, err error) bool {
		j.res = make(chan ebcdicResult, 1)
		select {
		case order <- j:
		case <-ctx.Done():
			return false
		}
		if err != nil {
			j.res <- ebcdicResult{err: err}
			return true
		}
		select {
		case jobs <- j:
		case <-ctx.Done():
			return false
		}
		return true
	}
	name := filepath.Base(p.path)
	var first int64
	if p.fixed {
		for {
			buf := make([]byte, p.recLen*rows)
			n, err := io.ReadFull(in, buf)
			full := n / p.recLen
			if full > 0 {
				if !emit(&ebcdicJob{buf: buf, n: full, first: first}, nil) {
					return
				}
				first += int64(full)
			}
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				if rest := n - full*p.recLen; rest > 0 {
					emit(&ebcdicJob{}, fmt.Errorf("READ_FAILED: %s ends with a partial record: %d bytes after record %d, a record is %d",
						name, rest, first, p.recLen))
				}
				return
			}
			if err != nil {
				emit(&ebcdicJob{}, fmt.Errorf("READ_FAILED: %s: %v", name, err))
				return
			}
		}
	}
	rr := reader.NewWithConfig(in, p.rcfg)
	for {
		j := &ebcdicJob{first: first}
		for j.n < rows {
			rec, err := rr.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				emit(&ebcdicJob{}, fmt.Errorf("READ_FAILED: %s: reading record %d: %v", name, first+int64(j.n)+1, err))
				return
			}
			j.recs = append(j.recs, append([]byte(nil), rec...))
			j.n++
		}
		if j.n == 0 {
			return
		}
		first += int64(j.n)
		if !emit(j, nil) {
			return
		}
		if j.n < rows {
			return
		}
	}
}

// decode turns one block into a frame. With skipping on, a record that does
// not decode is left out and described in the returned skips.
func (p *ebcdicPlan) decode(j *ebcdicJob, sc *parquetw.Scratch) (*frame.Frame, blockSkips, error) {
	var batches []arrow.RecordBatch
	var sk blockSkips
	if p.flat != nil && j.buf != nil {
		// The column-at-a-time path cannot say which record of a block was bad:
		// it declines the whole block (ok false) on the first invalid cell. A
		// block it declines is replayed record by record below, which is how
		// artio-extract does it too, and which isolates exactly the bad record.
		if rec, ok := p.flat.DecodeBlock(j.buf, j.n, sc); ok {
			batches = []arrow.RecordBatch{rec}
		}
	}
	if batches == nil {
		var err error
		if batches, sk, err = p.decodeRecords(j); err != nil {
			return nil, sk, err
		}
	}
	if len(batches) == 0 {
		return frame.New(p.fields), sk, nil
	}
	// Without skipping the record writer flushes once, at Close. A skipped
	// record flushes the rows before it, so a block can come back as several
	// batches, in record order.
	if len(batches) > 1 && p.skip == nil {
		return nil, sk, fmt.Errorf("READ_FAILED: the decoder returned %d batches for one block", len(batches))
	}
	out, err := p.frameOf(batches[0])
	if err != nil {
		return nil, sk, err
	}
	for _, b := range batches[1:] {
		f, err := p.frameOf(b)
		if err != nil {
			return nil, sk, err
		}
		out.AppendFrame(f)
	}
	return out, sk, nil
}

// decodeRecords is the record-at-a-time path (see the file comment).
func (p *ebcdicPlan) decodeRecords(j *ebcdicJob) ([]arrow.RecordBatch, blockSkips, error) {
	var got []arrow.RecordBatch
	var sk blockSkips
	bhv := p.bhv
	bhv.Transform = func(rec arrow.Record) (arrow.Record, error) {
		rec.Retain()
		got = append(got, rec)
		return rec.NewSlice(0, 0), nil
	}
	w, err := parquetw.NewWriter(io.Discard, p.root, p.dec, compress.Codecs.Uncompressed, j.n+1, bhv)
	if err != nil {
		return nil, sk, fmt.Errorf("READ_FAILED: %v", err)
	}
	if p.mixed != nil {
		w.SetDBCS(p.mixed)
	}
	for i := 0; i < j.n; i++ {
		var rec []byte
		if j.buf != nil {
			rec = j.buf[i*p.recLen : (i+1)*p.recLen]
		} else {
			rec = j.recs[i]
		}
		if err := w.WriteRecord(rec); err != nil {
			if p.skip != nil {
				// WriteRecord has already taken the half-built row back out
				// and kept the rows before it; carry on with the next record.
				if sk.n == 0 {
					sk.first, sk.reason = j.first+int64(i)+1, err.Error()
				}
				sk.n++
				continue
			}
			_ = w.Close()
			return nil, sk, fmt.Errorf("READ_FAILED: %s: record %d: %v", filepath.Base(p.path), j.first+int64(i)+1, err)
		}
	}
	if err := w.Close(); err != nil {
		return nil, sk, fmt.Errorf("READ_FAILED: %s: %v", filepath.Base(p.path), err)
	}
	return got, sk, nil
}

// frameOf picks the declared columns out of a decoded block and converts them
// to the frame's columns. A decimal at the declared scale goes straight from
// the 128-bit Arrow value to the frame's int64; an integer field declared as a
// decimal is scaled; everything else is bulkFromArrow / valueFromArrow, shared
// with the Iceberg source.
func (p *ebcdicPlan) frameOf(rec arrow.RecordBatch) (*frame.Frame, error) {
	n := int(rec.NumRows())
	b := frame.NewSized(p.fields, n)
	for c, at := range p.pick {
		col := rec.Column(at)
		want := p.fields[c]
		dst := b.Col(c)
		switch a := col.(type) {
		case *array.Decimal128:
			if want.Kind == frame.KindDecimal && fixedDecimal(dst, a, want) {
				continue
			}
		case *array.Int32, *array.Int64:
			if want.Kind == frame.KindDecimal {
				if err := intAsDecimal(dst, col, want); err != nil {
					return nil, err
				}
				continue
			}
		}
		if bulkFromArrow(dst, col, want) {
			continue
		}
		for r := 0; r < n; r++ {
			dst.Append(valueFromArrow(col, r, want))
		}
	}
	return b, nil
}

// fixedDecimal fills dst from a Decimal128 column whose values fit an int64
// at the declared scale. It reports false (leaving dst untouched) when the
// scales differ, so the general conversion rescales instead, and when a value
// does not fit an int64 after all: the declared precision is the writer's
// claim, not something the reader checked.
func fixedDecimal(dst *frame.Column, a *array.Decimal128, want frame.Field) bool {
	dt := a.DataType().(*arrow.Decimal128Type)
	if dt.Scale != want.Scale() || dt.Precision > decimal.NarrowPrecision {
		return false
	}
	vals := make([]int64, a.Len())
	for i, v := range a.Values() {
		lo := int64(v.LowBits()) // #nosec G115 -- the low word of a two's-complement 128-bit value; the next line keeps it only when the high word is its sign extension
		if v.HighBits() != lo>>63 {
			return false
		}
		vals[i] = lo
	}
	var null func(int) bool
	if a.NullN() > 0 {
		null = a.IsNull
	}
	dst.AppendFixed(vals, null)
	return true
}

// intAsDecimal reads an integer field declared decimal(p,s): the value, at s.
func intAsDecimal(dst *frame.Column, col arrow.Array, want frame.Field) error {
	for r := 0; r < col.Len(); r++ {
		if col.IsNull(r) {
			dst.Append(frame.NullOf(frame.KindDecimal))
			continue
		}
		var v int64
		switch a := col.(type) {
		case *array.Int32:
			v = int64(a.Value(r))
		case *array.Int64:
			v = a.Value(r)
		}
		moved, err := decimal.Rescale(v, 0, want.Scale())
		if err != nil {
			dst.Append(frame.NullOf(frame.KindDecimal))
			continue
		}
		dst.Append(frame.Decimal(moved, want.Scale()))
	}
	return nil
}
