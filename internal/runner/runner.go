// Package runner executes a pipeline document.
//
// Execution is strictly eager: every node is materialised in declaration order
// and held until the last consumer has used it. There is no optimiser and no
// lazy plan, which is the trade this engine makes — it gives up whole-plan
// rewriting in exchange for starting in milliseconds instead of seconds.
//
// The consequences are worth stating plainly rather than discovering later:
//
//   - A filter is applied where it is declared, not pushed through a join. The
//     one pushdown that survives is the projection into the database, because
//     that happens at read time and needs no plan.
//   - Every intermediate frame is resident. Data larger than memory is the
//     boundary of this design, not a tuning problem, and the manifest records
//     peak row counts so that boundary is visible before it is hit.
package runner

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/xogtatech/artio-etl/internal/plan"

	"github.com/xogtatech/artio-etl/internal/execute"

	"github.com/xogtatech/artio-etl/internal/cdc"

	"github.com/xogtatech/artio-etl/internal/aggregate"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/deliver"
	"github.com/xogtatech/artio-etl/internal/egress"
	"github.com/xogtatech/artio-etl/internal/frame"
	"github.com/xogtatech/artio-etl/internal/guards"
	"github.com/xogtatech/artio-etl/internal/joins"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/predicate"
	"github.com/xogtatech/artio-etl/internal/progress"
	"github.com/xogtatech/artio-etl/internal/quality"
	"github.com/xogtatech/artio-etl/internal/reveal"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/targets"
	"github.com/xogtatech/artio-etl/internal/transforms"
)

// Result is everything a run produced.
type Result struct {
	Pipeline  string            `json:"pipeline"`
	RunID     string            `json:"runId"`
	StartedAt string            `json:"startedAt"`
	Duration  string            `json:"durationMs"`
	Status    string            `json:"status"`
	Nodes     map[string]int    `json:"nodeRowCounts"`
	Targets   []targets.Written `json:"targets"`
	// Merges reports each historized merge: rows written, closed, deleted,
	// unchanged. What an scd2 load did is the number a reviewer asks for.
	Merges     []targets.MergeResult `json:"merges,omitempty"`
	Skipped    []string              `json:"skipped,omitempty"`
	DeadLetter []targets.Written     `json:"deadLetter,omitempty"`
	Violations []quality.Violation   `json:"qualityViolations,omitempty"`
	Inputs     []string              `json:"inputs"`
	// RowsRead counts what each source actually delivered — the number that
	// proves a pushed-down filter bit only what it needed.
	RowsRead map[string]int64 `json:"rowsRead,omitempty"`
	// Spilled names the joins that went to disk to stay inside the budget. It
	// is reported rather than logged because "the run was slow" and "the run
	// was slow because it was given too little memory" are the same observation
	// only if the second one is written down.
	Spilled []string `json:"spilled,omitempty"`
	// OverBudget names the joins that exceeded the declared
	// budget, with what it actually held.
	//
	// Spilling divides a join's hash table and nothing else, so when the output
	// is what does not fit there is nothing the engine can do about it — and
	// when a single key carries most of the build side there is nothing to
	// divide, because re-partitioning cannot separate rows that are equal.
	// Saying so is the difference between a budget that is a guarantee and a
	// budget that is a setting which appears to have been accepted.
	OverBudget []string `json:"overBudget,omitempty"`
	// SkippedRecords reports, per block, the source records dropped because
	// they did not decode (an EBCDIC file read with Options.SkipBadRecords).
	// RowsRead and Nodes count decoded rows only; a skipped record is in
	// neither, and never reaches a quality gate. Absent when nothing was
	// skipped. The run manifest schema has no room for it (it sets
	// additionalProperties false), so it travels in the detail file.
	SkippedRecords []SkippedRecords `json:"skippedRecords,omitempty"`
	// Reveal reports, per revealed column, the values revealed, the values
	// sent to the vault and the requests that carried them: the run's side
	// of the vault's audit, joined to it by runId (the requests' query_id).
	Reveal []reveal.Count `json:"reveal,omitempty"`
	// Deliveries reports each delivery target (contract 1.13): where it
	// went, how many rows, and whether it was committed, aborted or its
	// commit's outcome is unknown (commit_unknown). A failed run lists the
	// deliveries it aborted.
	Deliveries []deliver.Delivered `json:"deliveries,omitempty"`
	// Reveals is what each revealed column asked of its vault: requests and
	// values, and the vault's request ids, which join the run to the vault's
	// audit lines. A failed run carries what was asked before it failed and
	// the request that failed. Never a value, token or subject.
	Reveals []reveal.ColumnReveals `json:"reveals,omitempty"`
	Failure *Failure               `json:"error,omitempty"`
	// Transport records each catalog the run reaches without verifying its
	// server's certificate (rest.tls.skip-verify true): the customer's
	// choice for its own catalog, allowed and warned.
	Transport []sources.CatalogTransport `json:"transport,omitempty"`
	// Proxy is the proxy the run's HTTP clients went through, as
	// scheme://host:port with any credentials REDACTED ("https:<a> http:<b>"
	// when HTTPS_PROXY and HTTP_PROXY differ), or null for direct connections.
	// Loopback, link-local and metadata addresses are direct either way.
	// The proxy chose the address each proxied connection reached; TLS was
	// still verified against the destination.
	Proxy *string `json:"proxy"`
	// Warnings records, per block, each reader setting that weakens a
	// source's transport (an EBCDIC file source's s3_endpoint over plain
	// http, as mainframeconv's Config.Warnings reports it). The setting is
	// the customer's, so the run is not refused; it is warned on stderr and
	// written down here. Absent when there is none.
	Warnings []SourceWarning `json:"warnings,omitempty"`
	// MetricsPush records the Pushgateway the result's gauges were pushed to
	// (--metrics-push): its origin, never its path or user info, and its
	// transport. Plain http to the customer's gateway is allowed and warned;
	// it is written down here. Absent when nothing was pushed.
	MetricsPush *MetricsPush `json:"metricsPush,omitempty"`

	// settle holds what a streamed quality gate leaves for the end of the run:
	// waiting for its dead letter to finish writing. See settleGates.
	settle []func() error
}

// MetricsPush is where a run's gauges were pushed.
type MetricsPush struct {
	Origin string `json:"origin"`
	// Transport is "tls" for https and "plaintext" for http.
	Transport string `json:"transport"`
}

// SourceWarning is one reader setting a block's source allowed but did not
// keep silent.
type SourceWarning struct {
	Block   string `json:"block"`
	Warning string `json:"warning"`
}

// recordSourceWarnings writes a block's source warnings into the result and
// says each one on w, so a setting allowed for the customer's sake is never
// silent.
func recordSourceWarnings(res *Result, block string, warnings []string, w io.Writer) {
	for _, text := range warnings {
		res.Warnings = append(res.Warnings, SourceWarning{Block: block, Warning: text})
		fmt.Fprintf(w, "warning: block %s: %s\n", block, text)
	}
}

// SkippedRecords is what one block's source dropped.
type SkippedRecords struct {
	Block string `json:"block"`
	Count int64  `json:"count"`
	// FirstRecord is the 1-based number of the first dropped record in the
	// file, and Reason why it failed to decode.
	FirstRecord int64  `json:"firstRecord"`
	Reason      string `json:"reason"`
}

// Failure carries the typed error a run ended with.
type Failure struct {
	Code      string `json:"code"`
	Pointer   string `json:"pointer,omitempty"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// Options configures a run.
type Options struct {
	Connections *contract.Connections
	Catalogs    sources.Catalogs
	Params      guards.Params
	Warehouse   string
	Format      string
	// DryRun resolves and computes everything but writes nothing.
	DryRun bool
	// Budget is the memory ceiling for the run. The zero value is unbounded.
	Budget memory.Budget
	// JoinWorkers is how many probe workers each streaming join may use. Zero
	// divides the machine between the joins that run at once, which is the
	// right answer often enough that the flag exists mostly for measuring.
	JoinWorkers int
	// ShardBytes overrides how much build-side data one shard holds when a
	// join spills. Zero uses the default.
	ShardBytes int64
	// SourceReaders is how many connections one table is read over. Zero or
	// one keeps the single connection, which is the default because splitting
	// a read gives up the order its rows arrive in.
	SourceReaders int
	// MergeWorkers is how many key partitions a streamed history merge merges
	// at once. Zero divides the machine, bounded by Budget: each worker holds
	// one partition's two halves. One is the serial merge.
	MergeWorkers int
	// TargetWriters is how many part files a streaming target writes at once.
	// Zero or one keeps the single file, which is the default because writing
	// several trades the output's global row order for the parallelism.
	TargetWriters int
	// Progress receives per-node counts as batches pass, for a watcher outside
	// the run. Nil means nobody is watching, and costs a nil check per batch.
	Progress *progress.Collector
	// Ctx cancels a run whose caller has given up on it — a database that has
	// stopped answering, or a process the scheduler is tearing down. Sources
	// honour it; nil means context.Background.
	Ctx context.Context
	// SkipBadRecords lets an EBCDIC file source drop a record that does not
	// decode instead of failing the run on it, up to this many (the run fails
	// when more are dropped). Zero fails on the first bad record, as the
	// PySpark engine does. This is the caller's choice, not the document's:
	// the document cannot ask for it. See SkippedRecords on the Result.
	SkipBadRecords int64
	// SkipBadFraction additionally bounds the dropped share of a file's
	// records (0.01 is one percent), checked once the file has been read.
	SkipBadFraction float64
	// Egress is the run's --egress (or $ARTIO_EGRESS): protected, permitted
	// or empty. It can only tighten: protected holds every destination of a
	// revealed column to protected. See internal/egress.
	Egress string
}

// Run executes the document.
func Run(doc *contract.Document, opts Options) (*Result, error) {
	// A process that runs pipelines back to back starts each on the heap the
	// last one left: collect it first when there is a lot of it, so the run's
	// peak is its own (the harness runs four reps in one process, and the
	// second rep's resident set carried the first's frames until the
	// collector got to them).
	memory.Reclaim()
	// Options.Ctx is documented as "nil means context.Background", and the
	// iceberg-go writers panic on a nil parent rather than treating it so.
	if opts.Ctx == nil {
		opts.Ctx = context.Background()
	}
	started := time.Now().UTC()
	// current_timestamp, now and current_date answer the instant this run began,
	// as Spark's answer the instant the query did: one value for the whole run.
	transforms.SetRunStart(started)
	res := newResult(doc, started)
	// Whichever way the run leaves — the end, or any of the fail paths, which
	// all set Status on this same result — a watcher is told it is over. A
	// progress view left saying "running" after the process has gone is worse
	// than no view at all.
	defer func() { opts.Progress.Finish(res.Status) }()

	// A change stream has no end for a run to reach.
	if doc.HasCDC() {
		for _, b := range doc.Pipeline.Blocks {
			if b.IsCDC() {
				return fail(res, started, cdc.ErrRequiresServe, "", fmt.Errorf(
					"block %q reads a change log, which runs until it is stopped; run this document with `artio-etl serve --file <document>` "+
						"(or `artio-etl replay` to re-stream from a position), not `run`", b.Name))
			}
		}
	}

	// Declare the whole shape before any of it runs. A watcher that connects
	// during the first read would otherwise see an empty panel until a source
	// returned its first batch — several seconds on a large table — and then
	// a pipeline apparently assembling itself out of nothing. Every block and
	// join is known from the document, so the picture can be complete from
	// the first frame and fill in.
	for _, b := range doc.Pipeline.Blocks {
		opts.Progress.Declare(b.Name)
	}
	for _, j := range doc.Pipeline.Joins {
		opts.Progress.Declare(j.Name)
	}

	// Refuse anything this engine cannot honour before reading a row, so an
	// unsupported feature is a typed error rather than a plausible wrong result.
	if err := plan.Check(doc); err != nil {
		return fail(res, started, "UNSUPPORTED_FEATURE", "", err)
	}

	// Egress: a revealed column bound for a destination that is not stated
	// on premises refuses the run here, before the vault is asked for
	// anything and before a source or a destination is opened.
	if err := egress.Check(doc, opts.Connections, opts.Catalogs, opts.Egress); err != nil {
		return failEgress(res, started, err)
	}

	// A catalog reached without verifying its server is the customer's
	// choice: recorded and warned. A malformed setting is refused.
	unverified, err := opts.Catalogs.Unverified(doc.CatalogNames())
	if err != nil {
		return fail(res, started, "UNSUPPORTED_CATALOG", "", err)
	}
	res.Transport = unverified
	for _, u := range unverified {
		fmt.Fprintf(os.Stderr, "warning: %s\n", u.Note)
	}

	// Placeholders are resolved before the plan, so the planner compiles the
	// filter the run will use — `IN (${ids})` is not a filter until ids is —
	// and a missing parameter fails the run before it reads. The document is
	// copied where it is changed; the caller's is left as loaded.
	params := withDefaults(doc.Pipeline.Parameters, opts.Params)
	expanded, err := expandDocument(doc, params)
	if err != nil {
		code := "MISSING_PARAMETER"
		if errors.Is(err, guards.ErrInvalidParameter) {
			code = "INVALID_PARAMETER"
		}
		return fail(res, started, code, "", err)
	}
	doc = expanded
	// A block filter's placeholder is substituted as text, so the filter the
	// run compiles is known only now: egress answers again for it, still
	// before the vault is asked or anything is opened.
	if err := egress.Check(doc, opts.Connections, opts.Catalogs, opts.Egress); err != nil {
		return failEgress(res, started, err)
	}

	// The plan is made before anything is opened: which nodes have to be whole,
	// and what shape every node will be. A schema error is then a refusal
	// rather than a failure part-way through reading a database.
	pl, err := plan.Build(doc, opts.DryRun)
	if err != nil {
		// A name a step uses that its input does not carry is the same
		// refusal validate gives: its code, its pointer, its message.
		var named *plan.NameError
		if errors.As(err, &named) {
			return fail(res, started, plan.CodeColumnNotFound, named.Pointer, err)
		}
		return fail(res, started, "SCHEMA_INVALID", "", err)
	}
	nodes := map[string]*execute.Node{}

	// A document that reveals is checked against the environment before any
	// source opens: a vault with no address, or no workload token, refuses
	// the run rather than failing it part-way through a read.
	var revealer *reveal.Client
	if doc.HasReveal() {
		cfg, err := reveal.ConfigFromEnv()
		if err == nil {
			revealer, err = reveal.New(cfg)
		}
		if err == nil {
			err = revealer.Check(doc)
		}
		if err != nil {
			return fail(res, started, reveal.CodeFailed, "", err)
		}
		// Whichever way the run ends, the result says what was asked.
		defer func() { res.Reveals = revealer.Ledger() }()
	}

	// Every streaming join gets a share of the machine rather than all of it;
	// they run at the same time, on different batches.
	joinWorkers := opts.JoinWorkers
	if joinWorkers < 1 {
		joinWorkers = plan.WorkersPerJoin(pl.Streaming)
	}

	// Streamed joins report what they did only once their stream has been
	// drained, which happens at the target. The order is kept so two runs of
	// one pipeline report in the same order.
	type shardReport struct {
		name  string
		stats *joins.Stats
	}
	var sharded []shardReport

	// A guard that skips a join or target can leave its producer's stream
	// unconsumed — the plan counts declared uses, not effective ones, and it
	// cannot know which guards will be off until the run gets there. Drain
	// whatever nobody ranged over, on every exit: a stream nobody ranges over
	// never returns, so the cursor behind it stays open until the process
	// does.
	defer func() {
		for name, n := range nodes {
			if err := n.Drain(); err != nil && res.Status == "succeeded" {
				fail(res, started, "READ_FAILED", "", fmt.Errorf("%s: %w", name, err))
			}
		}
		// A failed run still closes the dead letters it opened.
		if err := res.settleGates(); err != nil && res.Status == "succeeded" {
			failGate(res, started, err)
		}
		if revealer != nil {
			res.Reveal = revealer.Stats()
		}
	}()

	// Deliveries are opened before anything is read: a destination that is
	// unreachable, a table without the block's columns or a file that
	// already exists refuses the run before a value is read or revealed.
	// Nothing is written yet. Each one is staged by its target below and
	// committed only once every target and gate has succeeded; any failure
	// aborts all of them (see the commit step at the end).
	staged := map[int]*deliver.Staged{}
	var planned []deliver.Delivered
	defer func() {
		var out []deliver.Delivered
		for i := range doc.Pipeline.Targets {
			if st := staged[i]; st != nil {
				st.Abort() // a committed delivery is left as it is
				out = append(out, st.Result())
			}
		}
		res.Deliveries = append(out, planned...)
	}()
	for i, t := range doc.Pipeline.Targets {
		if !t.IsDelivery() || opts.DryRun {
			continue
		}
		st, err := deliver.Open(opts.Ctx, opts.Connections, i, t, pl.Schema[t.Block],
			deliver.Run{Pipeline: doc.Pipeline.Name, RunID: res.RunID, Revealed: doc.HasReveal()})
		if err != nil {
			return fail(res, started, deliver.CodeFailed, fmt.Sprintf("/pipeline/targets/%d", i), err)
		}
		staged[i] = st
	}

	// --- blocks -----------------------------------------------------------
	type blockSkipLog struct {
		block string
		log   *sources.SkipLog
	}
	var skipLogs []blockSkipLog
	// readApplied records, per block, whether its read evaluated every filter
	// it was given (the passthrough nodes below skip what it took whole).
	readApplied := map[string]bool{}
	for _, b := range doc.Pipeline.Blocks {
		if on, err := guards.Evaluate(b.When, params, res.Nodes); err != nil {
			return fail(res, started, "GUARD_FAILED", "", err)
		} else if !on {
			res.Skipped = append(res.Skipped, b.Name)
			continue
		}
		// A source's batches are bounded in bytes only when the run declared a
		// budget; otherwise a row count is left to give the throughput.
		// A generator changes what the block's filters and limit mean to the
		// source. The filters that name a generated column are not the
		// source's, and a limit counts the rows after the expansion, so the
		// rows read cannot be capped: both are applied downstream of it.
		gp := pl.Gen[b.Name]
		readFilters, readLimit := b.Filters, rowLimit(b.Limit)
		if gp != nil {
			readFilters, readLimit = gp.SourceFilters, 0
		}
		var skipLog *sources.SkipLog
		if opts.SkipBadRecords > 0 || opts.SkipBadFraction > 0 {
			skipLog = &sources.SkipLog{Max: opts.SkipBadRecords, MaxFraction: opts.SkipBadFraction}
		}
		src, err := sources.Open(b.Source, b.Columns, opts.Connections, opts.Catalogs,
			sources.ReadOptions{
				Skip:    skipLog,
				Bounded: opts.Budget.Allocated > 0,
				Readers: opts.SourceReaders,
				Ctx:     opts.Ctx,
				Filters: append(append([]string{}, readFilters...), pl.Pushed[b.Name]...),
				// Downstream conjuncts only the engine can state, for a reader
				// that selects rows before it materialises columns.
				EngineFilters: pl.EngineOnly[b.Name],
				Limit:         readLimit,
			})
		if err != nil {
			return fail(res, started, "READ_FAILED", "", err)
		}
		// Revealed columns are clear from here on: every filter, transform,
		// join and target in the document sees the value, never the token.
		if revealer != nil && b.Reveals() {
			if src.Batches, err = reveal.Stream(opts.Ctx, src.Batches, src.Fields, b, revealer, res.RunID); err != nil {
				return fail(res, started, reveal.CodeFailed, "", err)
			}
		}
		// A row larger than the budget is refused where it is read, not
		// where an operator later tries to hold it.
		src.Batches = opts.Budget.RefuseOversizeRows(src.Batches, "block "+b.Name)
		res.Inputs = append(res.Inputs,
			fmt.Sprintf("%s/%s", src.Dataset.Namespace, src.Dataset.Name))
		readApplied[b.Name] = src.FiltersApplied()
		if src.Skips != nil {
			skipLogs = append(skipLogs, blockSkipLog{b.Name, src.Skips})
		}
		recordSourceWarnings(res, b.Name, src.Warnings, os.Stderr)

		// Count the read itself. Whether this block ends up streamed or
		// collected is the planner's business and changes when another join
		// is added; a watcher should see a large table arriving either way.
		if opts.Progress != nil {
			name := b.Name
			src.Batches = execute.Observed(src.Batches, func(rows int, bytes int64) {
				opts.Progress.Add(name, rows, bytes)
			})
		}

		// A block carrying a window function reads whole-frame: its values
		// answer questions about position among peers, which no batch can
		// answer alone. The source is collected raw, then the projection runs
		// once over everything.
		var n *execute.Node
		if pl.Window[b.Name] {
			p, err := execute.NewProjection(src.Fields, b.Columns)
			if err != nil {
				return fail(res, started, "PROJECTION_FAILED", "", err)
			}
			// What the node downstream will certainly discard is not computed:
			// its conjuncts on the window columns run first. A block that is
			// held whole (a gate, a row-count guard, a second reader) keeps
			// every row, as it always did.
			var wanted []*predicate.Expr
			if !pl.Materialise[b.Name] && b.Quality == nil {
				wanted = pl.Early[b.Name]
			}
			// A source that can be read again is read twice: the columns the
			// windows need first, everything for the surviving rows second.
			readFilters := append(append([]string{}, readFilters...), pl.Pushed[b.Name]...)
			bs := b
			// A block that reveals is read once: a second pass would ask the
			// vault for the same values again, and the first, narrow pass
			// may not carry the subject an encrypted value opens under.
			var two *execute.Node
			ok := false
			if !b.Reveals() {
				two, ok, err = execute.TwoPassWindow(b, p, src, wanted, readFilters,
					func(cols []contract.Column, snapshot string, positions bool, keep []int64) (*sources.Streamed, error) {
						s := bs.Source
						s.SnapshotID = snapshot
						st, err := sources.Open(s, cols, opts.Connections, opts.Catalogs, sources.ReadOptions{
							Bounded: opts.Budget.Allocated > 0, Readers: opts.SourceReaders, Ctx: opts.Ctx,
							Filters: readFilters, Limit: readLimit, Positions: positions, Keep: keep,
						})
						if err == nil {
							st.Batches = opts.Budget.RefuseOversizeRows(st.Batches, "block "+bs.Name)
						}
						return st, err
					})
			}
			if err != nil {
				return fail(res, started, "READ_FAILED", "", err)
			}
			if ok {
				n = two
				goto built
			}
			raw, err := frame.CollectOwned(src.Batches)
			if err != nil {
				return fail(res, started, "READ_FAILED", "", err)
			}
			if raw == nil {
				raw = frame.New(src.Fields)
			}
			memory.Reclaim()
			// The windows are answered once, over the whole frame; everything
			// else in the block is a function of one row, so it runs a morsel
			// at a time on every core and streams on to whatever reads the
			// block, rather than being materialised for all rows at once.
			//
			// A block that does not ask for its input order is answered a run
			// of window partitions at a time: a piece's rows are gathered,
			// answered, filtered and projected together and handed on, so no
			// row's answers wait for the rows read before it. The rows leave
			// grouped by partition. preserveOrder, or a block that cannot be
			// answered that way, answers the whole frame first and hands the
			// rows on as they were read.
			//
			// Before either, a block of row_number whose reader keeps the
			// first few of each partition is answered for those rows alone,
			// in input order, which serves both.
			var winAt map[int]int
			var piece func(c int) (*frame.Frame, error)
			pieces := 0
			if len(wanted) > 0 {
				var ok bool
				piece, pieces, winAt, ok, err = p.WindowTop(raw, wanted, execute.WindowChunkRows)
				if err != nil {
					return fail(res, started, "PROJECTION_FAILED", "", err)
				}
				if !ok {
					piece = nil
				}
			}
			if piece == nil && !b.PreserveOrder {
				var ok bool
				piece, pieces, winAt, ok, err = p.WindowOrdered(raw, execute.WindowOrderedRows)
				if err != nil {
					return fail(res, started, "PROJECTION_FAILED", "", err)
				}
				if !ok {
					piece = nil
				}
			}
			var batches frame.Stream
			if piece == nil {
				batches, winAt, err = p.WindowBatches(raw, execute.WindowChunkRows)
				if err != nil {
					return fail(res, started, "PROJECTION_FAILED", "", err)
				}
			}
			early, earlyIndex := p.EarlyFilters(wanted, winAt)
			project := func(batch *frame.Frame) (*frame.Frame, error) {
				if len(early) > 0 {
					var err error
					if batch, err = predicate.KeepRows(batch, early, earlyIndex); err != nil {
						return nil, err
					}
					if batch.NumRows() == 0 {
						return frame.NewSized(p.Fields, 0), nil
					}
				}
				return p.ApplyWindowed(batch, winAt, 1)
			}
			if piece != nil {
				n = execute.Streaming(p.Fields, execute.ParallelPieces(pieces, execute.ProjectWorkers(),
					func(c int) (*frame.Frame, error) {
						batch, err := piece(c)
						if err != nil {
							return nil, err
						}
						if batch.NumRows() == 0 {
							return frame.NewSized(p.Fields, 0), nil
						}
						return project(batch)
					}))
			} else {
				n = execute.Streaming(p.Fields, execute.ParallelMap(batches, execute.ProjectWorkers(), project))
			}
		} else {
			fields, batches, err := execute.BlockStream(src.Fields, src.Batches, b, gp)
			if err != nil {
				return fail(res, started, "PROJECTION_FAILED", "", err)
			}
			n = execute.Streaming(fields, batches)
		}

	built:
		if n == nil {
			return fail(res, started, "INTERNAL", "", fmt.Errorf("block %q produced no node", b.Name))
		}

		// A block can carry its own quality gate, and it applies here — before
		// anything downstream reads the node, so quarantined rows never reach
		// a join or a target. The plan materialises a gated block for exactly
		// this reason: the gate is a question about the whole dataset.
		if b.Quality != nil && plan.GateStreams(b.Quality) && n.Streams() {
			// A quarantine gate over one-cell rules is a stage of the stream:
			// the frame is never held (see gatedStream).
			g, err := gatedStream(n, b.Quality, b.Name, res.RunID, started,
				targets.Options{Warehouse: opts.Warehouse, Format: opts.Format}, opts, res, opts.DryRun)
			if err != nil {
				return failGate(res, started, err)
			}
			n = g
			if pl.Materialise[b.Name] {
				f, err := n.Collect()
				if err != nil {
					var gf *execute.CodedError
					if errors.As(err, &gf) {
						return failGate(res, started, err)
					}
					return fail(res, started, "READ_FAILED", "", err)
				}
				res.Nodes[b.Name] = f.NumRows()
			}
		} else if b.Quality != nil {
			f, err := n.Collect()
			if err != nil {
				return fail(res, started, "READ_FAILED", "", err)
			}
			gated, err := runQualityGate(f, b.Quality, b.Name, res.RunID, started,
				targets.Options{Warehouse: opts.Warehouse, Format: opts.Format}, opts, res, opts.DryRun)
			if err != nil {
				return failGate(res, started, err)
			}
			n = execute.Materialised(gated)
			res.Nodes[b.Name] = gated.NumRows()
		} else if pl.Materialise[b.Name] {
			f, err := n.Collect()
			if err != nil {
				return fail(res, started, "READ_FAILED", "", err)
			}
			res.Nodes[b.Name] = f.NumRows()
		}
		// Not watch(): this block's rows were counted as they were read, and
		// counting the node as well would report each row twice. Closing it
		// is still this node's business, since the read ending and the block
		// being finished with are not the same moment.
		opts.Progress.Close(b.Name)
		nodes[b.Name] = n
	}

	// --- joins ------------------------------------------------------------
	for _, j := range doc.Pipeline.Joins {
		if on, err := guards.Evaluate(j.When, params, res.Nodes); err != nil {
			return fail(res, started, "GUARD_FAILED", "", err)
		} else if !on {
			res.Skipped = append(res.Skipped, j.Name)
			continue
		}
		left, ok := nodes[j.Left]
		if !ok {
			return fail(res, started, "UNKNOWN_INPUT", "", fmt.Errorf("%q was not produced", j.Left))
		}
		var right *execute.Node
		if j.Type != "passthrough" {
			if right, ok = nodes[j.Right]; !ok {
				return fail(res, started, "UNKNOWN_INPUT", "", fmt.Errorf("%q was not produced", j.Right))
			}
		}

		aliases := map[string]string{}
		for _, a := range j.Aliases {
			aliases[a.Column] = a.As
		}
		spec := joins.Spec{
			Type:      joins.Type(j.Type),
			LeftKeys:  j.Using,
			RightKeys: j.Using,
			Aliases:   aliases,
			Budget:    opts.Budget,
		}

		// --- the streaming path --------------------------------------------
		aggIn, aggStreams := pl.AggIn[j.Name]
		if (!pl.Materialise[j.Name] || aggStreams) && plan.StreamableJoin(j.Type) {
			ls, err := left.Take()
			if err != nil {
				return fail(res, started, "JOIN_FAILED", "", err)
			}
			fields := pl.Schema[j.Name]
			if aggStreams {
				fields = aggIn
			}

			var out frame.Stream
			if j.Type == "passthrough" {
				out = execute.PassthroughStream(ls, fields)
			} else {
				rs, err := right.Take()
				if err != nil {
					return fail(res, started, "JOIN_FAILED", "", err)
				}
				// A materialised build side knows exactly how many rows it
				// holds, which is what the shard count wants and what a stream
				// cannot say about itself.
				if right != nil && !right.Streams() {
					spec.BuildRows = int64(right.Rows)
				}
				stats := &joins.Stats{}
				spec.Workers = joinWorkers
				spec.ShardBytes = opts.ShardBytes
				out = joins.ExecuteSharded(ls, rs, spec, opts.Budget, stats)
				sharded = append(sharded, shardReport{j.Name, stats})
			}
			if aggStreams {
				// The grouping is fed the rows as they arrive, filtered in
				// the same pass that prepares them; the join's output is
				// never held. See execute.StreamAggregate.
				grouped, outFields, code, err := execute.StreamAggregate(out, fields, j)
				if err != nil {
					return failGate(res, started, &execute.CodedError{Code: code, Err: err})
				}
				done := execute.Streaming(outFields, grouped)
				execute.Watch(opts.Progress, j.Name, done)
				nodes[j.Name] = done
				continue
			}
			filters := j.Filters
			if j.Type == "passthrough" && readApplied[j.Left] {
				// The left block's read evaluated every conjunct routed into
				// it; only the filters it did not take whole remain.
				filters = nil
				for fi, text := range j.Filters {
					if a := pl.ScanApplied[j.Name]; fi >= len(a) || !a[fi] {
						filters = append(filters, text)
					}
				}
			}
			if out, err = execute.FilterStream(fields, out, filters); err != nil {
				return fail(res, started, "FILTER_FAILED", "", err)
			}
			joined := execute.Streaming(fields, out)
			execute.Watch(opts.Progress, j.Name, joined)
			nodes[j.Name] = joined
			continue
		}

		// --- the materialised path -----------------------------------------
		lf, err := left.Collect()
		if err != nil {
			return fail(res, started, "READ_FAILED", "", err)
		}
		var rf *frame.Frame
		if right != nil {
			if rf, err = right.Collect(); err != nil {
				return fail(res, started, "READ_FAILED", "", err)
			}
		}

		out, err := joins.Execute(lf, rf, spec)
		if err != nil {
			// A refused budget is its own outcome, not a broken join. The
			// pipeline is correct and the machine was too small for it, and an
			// operator reading JOIN_FAILED would go looking for the wrong
			// thing.
			var exceeded *memory.Exceeded
			if errors.As(err, &exceeded) {
				return fail(res, started, "MEMORY_BUDGET_EXCEEDED", j.Name, err)
			}

			return fail(res, started, "JOIN_FAILED", "", err)
		}
		if out.Spilled {
			res.Spilled = append(res.Spilled,
				fmt.Sprintf("%s (%d partitions)", j.Name, out.Partitions))
		}
		if out.OverBudget {
			// "held", not "result holds": the figure is the peak the join
			// reached, which is the largest build-side partition when a hot
			// key put most of the rows in one of them, and the result only
			// when the result is the bigger of the two.
			res.OverBudget = append(res.OverBudget,
				fmt.Sprintf("%s (held %s)", j.Name, memory.FormatSize(out.Held)))
		}

		result := out.Frame
		if len(j.Filters) > 0 {
			result, err = execute.ApplyFilters(result, j.Filters)
			if err != nil {
				return fail(res, started, "FILTER_FAILED", "", err)
			}
		}
		// Grouping happens after the join and after its filters: a filter
		// declared on the node selects the rows that are then grouped, which is
		// a WHERE rather than a HAVING.
		if j.Grouping() {
			specs := make([]aggregate.Spec, len(j.Aggregates))
			for i, a := range j.Aggregates {
				specs[i] = execute.AggregateSpec(a)
			}
			result, err = aggregate.Apply(result, j.GroupBy, specs)
			if err != nil {
				return fail(res, started, "AGGREGATE_FAILED", "", err)
			}
			// HAVING reads the grouped output, so it runs here and can name an
			// aggregate's alias. Applying it before the group-by would silently
			// turn it into a WHERE.
			if len(j.Having) > 0 {
				result, err = execute.ApplyFilters(result, j.Having)
				if err != nil {
					return fail(res, started, "HAVING_FAILED", "", err)
				}
			}
		} else if len(j.Having) > 0 {
			return fail(res, started, "HAVING_WITHOUT_GROUPING", "",
				fmt.Errorf("%q declares `having` but does not group", j.Name))
		}
		done := execute.Materialised(result)
		execute.Watch(opts.Progress, j.Name, done)
		nodes[j.Name] = done
		res.Nodes[j.Name] = result.NumRows()
	}

	// --- targets ----------------------------------------------------------
	for ti, t := range doc.Pipeline.Targets {
		// A skipped target is absent from the output and from lineage. An edge
		// into a table nothing was written to would be worse than no edge.
		if on, err := guards.Evaluate(t.When, params, res.Nodes); err != nil {
			return fail(res, started, "GUARD_FAILED", "", err)
		} else if !on {
			res.Skipped = append(res.Skipped, t.Label())
			if st := staged[ti]; st != nil {
				st.Abort()
				delete(staged, ti)
			}
			continue
		}
		n, ok := nodes[t.Block]
		if !ok {
			return fail(res, started, "UNKNOWN_INPUT", "", fmt.Errorf("%q was not produced", t.Block))
		}
		if t.IsDelivery() {
			// Staged, not delivered: the rows reach the destination's
			// staging (a transaction, a partial file, an open producer
			// transaction) and become visible at the commit step.
			if opts.DryRun {
				f, err := n.Collect()
				if err != nil {
					return fail(res, started, "READ_FAILED", "", err)
				}
				planned = append(planned, deliver.Plan(ti, t, f.NumRows()))
				continue
			}
			batches, err := n.Take()
			if err != nil {
				return fail(res, started, "READ_FAILED", "", err)
			}
			if err := staged[ti].Write(opts.Ctx, n.Fields, batches); err != nil {
				// The stream's own failure (a read, a vault's refusal) keeps
				// its code; a delivery's carries DELIVERY_REFUSED or _FAILED.
				return fail(res, started, "READ_FAILED", fmt.Sprintf("/pipeline/targets/%d", ti), err)
			}
			continue
		}
		// A target may declare its own format, which wins over the run's
		// --format default; the flag is a default, not an override.
		format := t.Format
		if format == "" {
			format = opts.Format
		}
		opt := targets.Options{Warehouse: opts.Warehouse, Format: format, Budget: opts.Budget}

		// A quality gate is a question about the whole dataset — uniqueness,
		// and a failing fraction against a tolerance — so it cannot be answered
		// a batch at a time and its input is materialised by the plan. It runs
		// in dry-run mode too: "resolve and compute but write nothing" still
		// answers whether the gate would fail, or a dry run would report
		// success where the real run fails QUALITY_VIOLATION.
		var gated *frame.Frame // non-nil once a gate has spoken
		rowsForDryRun := 0
		if t.Quality != nil {
			f, err := n.Collect()
			if err != nil {
				return fail(res, started, "READ_FAILED", "", err)
			}
			toWrite, err := runQualityGate(f, t.Quality, t.Block, res.RunID, started,
				opt, opts, res, opts.DryRun)
			if err != nil {
				return failGate(res, started, err)
			}
			gated = toWrite
			rowsForDryRun = toWrite.NumRows()
		}

		if opts.DryRun {
			res.Targets = append(res.Targets, targets.Written{
				Table: t.Table, Format: "(dry-run)", Mode: t.Load.Mode, RowCount: rowsForDryRun,
			})
			continue
		}

		// A catalog target commits through the catalog rather than landing
		// files: the whole frame is needed for a merge, so it is collected.
		if t.Catalog != "" || t.Format == "iceberg" {
			if t.Catalog == "" {
				return fail(res, started, "INVALID_TARGET", "", fmt.Errorf("target %q: an iceberg target names its catalog", t.Table))
			}
			cat, _, err := opts.Catalogs.OpenForWrite(opts.Ctx, t.Catalog)
			if err != nil {
				return fail(res, started, "CONNECTION_UNAVAILABLE", "", err)
			}
			var w *targets.IcebergWrite
			if gated == nil && n.Streams() {
				// Ungated rows reach the table a batch at a time; a history
				// merge partitions them by key onto disk and merges those
				// partitions several at a time, so no day is ever whole in
				// memory however many workers are on it.
				batches, err := n.Take()
				if err != nil {
					return fail(res, started, "READ_FAILED", "", err)
				}
				w, err = targets.WriteIcebergStream(
					opts.Ctx, cat, t, batches, n.Fields, map[string]string(params), opts.Budget, opts.MergeWorkers, opts.TargetWriters)
				if err != nil {
					return fail(res, started, "WRITE_FAILED", "", err)
				}
			} else {
				f := gated
				if f == nil {
					if f, err = n.Collect(); err != nil {
						return fail(res, started, "READ_FAILED", "", err)
					}
				}
				w, err = targets.WriteIceberg(opts.Ctx, cat, t, f, map[string]string(params))
				if err != nil {
					return fail(res, started, "WRITE_FAILED", "", err)
				}
			}
			res.Targets = append(res.Targets, w.Written)
			if w.Merge != nil {
				res.Merges = append(res.Merges, *w.Merge)
				// A merge that could not keep the budget belongs beside the
				// joins that could not, not only in the merge record: the
				// operator reading a run asks one question about memory, and
				// it should have one answer.
				if w.Merge.OverBudget {
					res.OverBudget = append(res.OverBudget,
						fmt.Sprintf("merge into %s (held %s)", w.Merge.Table,
							memory.FormatSize(w.Merge.Held)))
				}
			}
			continue
		}

		if err := targets.CheckFormat(format); err != nil {
			return fail(res, started, "INVALID_TARGET", "", err)
		}
		if gated != nil {
			w, err := targets.Write(gated, t.Table, t.Load.Mode, opt)
			if err != nil {
				return fail(res, started, "WRITE_FAILED", "", err)
			}
			res.Targets = append(res.Targets, *w)
			continue
		}

		// No gate: the rows go from the source to the file without the run
		// ever holding them.
		batches, err := n.Take()
		if err != nil {
			return fail(res, started, "WRITE_FAILED", "", err)
		}
		w, err := targets.WriteStreamParallel(
			batches, n.Fields, t.Table, t.Load.Mode, opt, opts.TargetWriters)
		if err != nil {
			return fail(res, started, "WRITE_FAILED", "", err)
		}
		res.Targets = append(res.Targets, *w)
	}

	if err := res.settleGates(); err != nil {
		return failGate(res, started, err)
	}

	// --- commit -----------------------------------------------------------
	// Every target has been written and every gate has passed: the staged
	// deliveries are committed, in declaration order. Each commits whole on
	// its own destination; if one fails, those after it are aborted, and
	// those before it, already committed, stay committed (the result says
	// which).
	for i := range doc.Pipeline.Targets {
		st := staged[i]
		if st == nil {
			continue
		}
		if err := st.Commit(opts.Ctx); err != nil {
			r, ferr := fail(res, started, deliver.CodeFailed, fmt.Sprintf("/pipeline/targets/%d", i), err)
			// A retry runs every delivery again. One already committed
			// would be delivered twice unless running it again is safe (a
			// file that replaces), so the run is then not retryable. Artio
			// does not reach into the destination to make a retry safe; it
			// says, in its own evidence, that this one is not.
			for j := 0; j < i; j++ {
				if prev := staged[j]; prev != nil && prev.Result().Status == deliver.StatusCommitted && !prev.ReplaySafe() {
					r.Failure.Retryable = false
				}
			}
			return r, ferr
		}
	}

	// A node that streamed counted its rows as they went past, so it can still
	// report a count — it just could not report one early enough for a guard,
	// which is why a counted node is materialised.
	blockNames := map[string]bool{}
	for _, b := range doc.Pipeline.Blocks {
		blockNames[b.Name] = true
	}
	// Every stream has been drained, so each skip log is complete.
	for _, l := range skipLogs {
		if n := l.log.Count(); n > 0 {
			first, why := l.log.First()
			res.SkippedRecords = append(res.SkippedRecords,
				SkippedRecords{Block: l.block, Count: n, FirstRecord: first, Reason: why})
		}
	}
	for name, n := range nodes {
		if _, known := res.Nodes[name]; !known {
			res.Nodes[name] = n.Rows
		}
		if blockNames[name] {
			res.RowsRead[name] = int64(n.Rows)
		}
	}
	for _, r := range sharded {
		if r.stats.Sharded {
			res.Spilled = append(res.Spilled,
				fmt.Sprintf("%s (%d shards, %d build rows, held %s)",
					r.name, r.stats.Partitions, r.stats.BuildRows,
					memory.FormatSize(r.stats.Held)))
		}
		if r.stats.OverBudget {
			res.OverBudget = append(res.OverBudget,
				fmt.Sprintf("%s (held %s)", r.name, memory.FormatSize(r.stats.Held)))
		}
	}

	res.Duration = fmt.Sprintf("%d", time.Since(started).Milliseconds())
	return res, nil
}

func newResult(doc *contract.Document, started time.Time) *Result {
	return &Result{
		Pipeline: doc.Pipeline.Name,
		RowsRead: map[string]int64{},
		RunID:    newRunID(started),
		// UTC with a Z, not RFC3339 in local time. A manifest travels between
		// machines and a "-04:00" offset makes two runs on two hosts
		// incomparable without knowing where each ran; the schema requires the
		// Z form for that reason.
		StartedAt: started.UTC().Format("2006-01-02T15:04:05.000Z"),
		Status:    "succeeded",
		Nodes:     map[string]int{},
	}
}

// CheckEgress answers the egress rule as Run does, for a caller that checks
// before resolving the connections' references. It returns nil when the
// document may run, and otherwise the failed result Run would have returned,
// whose Failure carries the code and message. conns are the connections as
// the file states them.
func CheckEgress(doc *contract.Document, conns *contract.Connections, cats sources.Catalogs, runEgress string) *Result {
	err := egress.Check(doc, conns, cats, runEgress)
	if err == nil {
		return nil
	}
	started := time.Now().UTC()
	refused, _ := failEgress(newResult(doc, started), started, err)
	return refused
}

func failEgress(res *Result, started time.Time, err error) (*Result, error) {
	code, pointer := egress.CodeRefused, ""
	var e *egress.Error
	if errors.As(err, &e) {
		code, pointer = e.Code, e.Pointer
	}
	return fail(res, started, code, pointer, err)
}

func fail(res *Result, started time.Time, code, pointer string, err error) (*Result, error) {
	// A refused budget is its own outcome wherever the stream carrying it
	// surfaced — a read, a write, a join — and is not worth a retry: the
	// pipeline is correct and the machine was too small for it.
	var exceeded *memory.Exceeded
	if errors.As(err, &exceeded) {
		code = "MEMORY_BUDGET_EXCEEDED"
	}
	// So is a reveal the vault refused or could not answer, wherever the
	// stream carrying it was being read.
	var revealed *reveal.Error
	isReveal := errors.As(err, &revealed)
	if isReveal {
		code = revealed.Code()
	}
	// A delivery says whether it was refused or failed.
	var delivered *deliver.Error
	isDelivery := !isReveal && errors.As(err, &delivered)
	if isDelivery {
		code = delivered.Code
	}
	res.Status = "failed"
	res.Duration = fmt.Sprintf("%d", time.Since(started).Milliseconds())
	res.Failure = &Failure{
		Code:    code,
		Pointer: pointer,
		Message: err.Error(),
		// A read or a write may succeed on a retry; a contract or projection
		// error will fail identically every time, so saying so saves a retry.
		Retryable: code == "READ_FAILED" || code == "WRITE_FAILED" || (isReveal && revealed.Retryable()) ||
			(isDelivery && delivered.Retryable()),
	}
	return res, err
}

// rowLimit reads a block's declared cap. Absent is zero, which every source
// reads as "no cap"; the contract refuses a declared zero, so the two cannot
// be confused.
func rowLimit(n *int) int {
	if n == nil {
		return 0
	}
	return *n
}
