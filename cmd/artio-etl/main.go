// Command artio-etl runs a pipeline document without a JVM.
//
// The verbs mirror the PySpark engine's on purpose — validate, plan, lineage,
// run — so the same document can be pointed at either engine and the outputs
// compared. Where this engine cannot do something yet it says so with a typed
// error rather than doing something approximate.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"github.com/xogtatech/artio-etl/internal/version"
	"github.com/xogtatech/artio-ingest/artio-secrets"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/pprof"
	"strings"
	"syscall"
	"time"

	"github.com/xogtatech/artio-etl/internal/cdcserve"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/egress"
	"github.com/xogtatech/artio-etl/internal/guards"
	"github.com/xogtatech/artio-etl/internal/lineage"
	"github.com/xogtatech/artio-etl/internal/manifest"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/observe"
	"github.com/xogtatech/artio-etl/internal/plan"
	"github.com/xogtatech/artio-etl/internal/progress"
	"github.com/xogtatech/artio-etl/internal/proxyenv"
	"github.com/xogtatech/artio-etl/internal/runner"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/spill"
	"github.com/xogtatech/artio-etl/internal/transforms"

	"github.com/xogtatech/artio-ingest/artio-secrets/secretenv"
)

func main() {
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	cmd := os.Args[1]
	// Before the flag set, because -version takes no other argument and an
	// installed binary has to be able to say which build it is without being
	// told what pipeline to run.
	switch cmd {
	case "-version", "--version", "version":
		fmt.Println(version.String("artio-etl"))
		os.Exit(0)
	}
	// Before anything reaches the network: a malformed HTTPS_PROXY is
	// refused here, naming the variable, and a proxy in use is said once.
	if _, err := proxyenv.Startup(os.Stderr); err != nil {
		fatal("INVALID_PROXY", err.Error())
	}
	if cmd == "maintain" {
		runMaintain(os.Args[2:])
		return
	}
	args := os.Args[2:]
	// `cdc status <document>`: a verb with a verb. The document may also come
	// first, as in `serve <document> --flag`, which is how the resident
	// commands read; every command still takes --file.
	if cmd == "cdc" {
		if len(args) == 0 || strings.HasPrefix(args[0], "-") {
			fatal("USAGE", "artio-etl cdc status <document>")
		}
		cmd, args = "cdc "+args[0], args[1:]
	}
	positional := ""
	if len(args) > 0 && !strings.HasPrefix(args[0], "-") {
		positional, args = args[0], args[1:]
	}
	fs := flag.NewFlagSet(cmd, flag.ExitOnError)
	file := fs.String("file", "", "pipeline document")
	from := fs.String("from", "", "replay: where to re-stream from, an offset (0/16B3748) or an RFC 3339 time")
	batchRows := fs.Int("batch-rows", 0, "serve: changes after which a batch is cut at the next transaction boundary; 0 is 10000")
	batchEvery := fs.Duration("batch-interval", 0, "serve: how long a batch may wait for more transactions; 0 is 1s")
	queueDepth := fs.Int("queue", 0, "serve: batches that may wait between the source and the table; 0 is 4")
	untilCaughtUp := fs.Bool("exit-when-caught-up", false, "serve, replay: stop once the table has everything the source has")
	connFile := fs.String("connections-file", "", "connections file")
	catFile := fs.String("catalogs-file", "", "catalogs file, needed for iceberg sources")
	warehouse := fs.String("warehouse", "", "output root for landed files")
	format := fs.String("format", "csv", "default landed file format: csv, jsonl or parquet; a target may declare its own")
	manifestDir := fs.String("manifest-dir", "", "where to write the run manifest")
	metricsPush := fs.String("metrics-push", os.Getenv("ARTIO_PUSHGATEWAY"),
		"Prometheus Pushgateway base URL to push the run's last-run gauges to (default $ARTIO_PUSHGATEWAY); empty means no push")
	manifestIn := fs.String("manifest", "", "metrics: a run manifest to push the gauges of")
	dryRun := fs.Bool("dry-run", false, "resolve and compute but write nothing")
	egressFlag := fs.String("egress", os.Getenv(egress.Env),
		"validate, run: the run's egress policy, protected or permitted (default $"+egress.Env+"). It can only tighten: "+
			"protected refuses every revealed column whatever the destination's entry states; permitted changes nothing")
	progressAddr := fs.String("progress-addr", "",
		"serve live per-node row and byte counts while the run executes, e.g. 127.0.0.1:8780; "+
			"an address with no host (:8780) binds 127.0.0.1, name 0.0.0.0 to listen on every interface. "+
			"GET /progress is server-sent events, /progress.json is one snapshot")
	progressOrigin := fs.String("progress-origin", "",
		"the one browser origin allowed to read the progress endpoints cross-origin, e.g. the UI at "+
			"http://localhost:5173; empty sends no CORS header")
	progressEvery := fs.Duration("progress-interval", 250*time.Millisecond,
		"how often the progress endpoint samples the run")
	commitSha := fs.String("commit-sha", "",
		"the commit the document was read at; recorded in the manifest. "+
			"Empty is written as \"local\", which marks a run against a working copy")
	lineageDir := fs.String("dir", "",
		"lineage: a directory of pipeline documents to emit the whole graph of, instead of --file")
	memSize := fs.String("memory", "",
		"memory this run may use, e.g. 4GiB; joins spill to disk rather than exceed it, and a "+
			"run that cannot stay inside it stops. Empty means unbounded. Must not exceed "+
			"what the host has.")
	overBudget := fs.Bool("permit-over-budget", false,
		"finish a run that cannot stay inside -memory instead of stopping it, recording what "+
			"it held. The shapes this covers — skew, and a result larger than the budget — "+
			"cannot be made to fit by spilling, so this is a decision to use more of the host "+
			"than was allocated")
	spillDir := fs.String("spill-dir", "", "where spill files go; empty uses the OS temp dir")
	shardSize := fs.String("shard-size", "",
		"how much build-side data one shard holds when a join spills, e.g. 256MiB; "+
			"empty uses the default")
	skipBad := fs.Int64("skip-bad-records", 0,
		"run: let an EBCDIC file source drop up to this many records that do not decode (counted as skippedRecords on the result); 0 fails on the first")
	skipBadFraction := fs.Float64("skip-bad-fraction", 0,
		"run: with or instead of --skip-bad-records, fail when more than this share of a file's records (0.01 is one percent) are dropped")
	sourceReaders := fs.Int("source-readers", 0,
		"connections one table is read over; 0 or 1 keeps one connection. Reading "+
			"over several parallelises the read and gives up the order rows arrive in")
	targetWriters := fs.Int("target-writers", 0,
		"part files a target writes at once. 0 is the default: half the cores, at most "+
			"eight, for an Iceberg table, and one file for any other target; 1 keeps one file. "+
			"Writing several parallelises the encoding and gives up the output's global row order")
	mergeWorkers := fs.Int("merge-workers", 0,
		"key partitions a streamed history merge merges at once; 0 divides the machine "+
			"within -memory, since each one holds a partition of both sides. 1 is the serial merge")
	joinWorkers := fs.Int("join-workers", 0,
		"probe workers per streaming join; 0 divides the machine between the joins "+
			"that run at once")
	maxValueSize := fs.String("max-value-size", "",
		"the most one call of repeat, space, array_repeat, lpad or rpad may produce for one row, "+
			"e.g. 64MiB; their count can come from the data, and a value over this stops the run "+
			"with VALUE_TOO_LARGE rather than being allocated. Empty uses the default, 16MiB")
	cpuProfile := fs.String("cpuprofile", "",
		"write a CPU profile of the run here. For finding which stage of a pipeline "+
			"is the one holding a core: go tool pprof -top <binary> <file>")
	var params paramFlag
	fs.Var(&params, "param", "run parameter as name=value; repeat for more")
	// A connection's urlRef and a catalog's propertiesRef env:NAME are read
	// from NAME_FILE; the plain variable only under -allow-env-secrets.
	applySecretMode := secretenv.AddFlags(fs)
	_ = fs.Parse(args)
	if err := applySecretMode(); err != nil {
		fatal("USAGE", err.Error())
	}
	if strings.TrimSpace(*maxValueSize) != "" {
		n, err := memory.ParseSize(*maxValueSize)
		if err != nil || n <= 0 {
			fatal("USAGE", fmt.Sprintf("--max-value-size %q is not a size such as 64MiB", *maxValueSize))
		}
		transforms.SetMaxValueBytes(n)
	}
	if *file == "" && positional != "" {
		*file = positional
	}

	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile) // #nosec G703 -- --cpuprofile: a file the operator names to receive the CPU profile
		if err != nil {
			fatal("USAGE", fmt.Sprintf("cpuprofile: %v", err))
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			fatal("USAGE", fmt.Sprintf("cpuprofile: %v", err))
		}
		defer func() {
			pprof.StopCPUProfile()
			_ = f.Close()
		}()
	}

	if cmd == "metrics" {
		// Push the gauges of an earlier run from its manifest: for a gateway
		// that was down when the run ended, or a dashboard stood up after it.
		// No document, no connections: the manifest is the whole input.
		if *manifestIn == "" || *metricsPush == "" {
			fatal("USAGE", "artio-etl metrics --manifest <run manifest> --metrics-push <pushgateway url>")
		}
		raw, err := os.ReadFile(*manifestIn) // #nosec G703 -- --manifest: the run manifest the operator names to push metrics from; only read
		if err != nil {
			fatalErr(err)
		}
		var res runner.Result
		if err := json.Unmarshal(raw, &res); err != nil {
			fatal("MALFORMED_MANIFEST", err.Error())
		}
		if err := observe.Push(context.Background(), *metricsPush, &res); err != nil {
			fatalErr(err)
		}
		fmt.Printf("pushed %s (%s) to %s\n", res.Pipeline, res.Status, res.MetricsPush.Origin)
		return
	}
	// Lineage across a directory answers a question one document cannot, so it
	// takes --dir instead of --file and never loads a single document.
	if cmd == "lineage" && *lineageDir != "" {
		printLineageAcross(*lineageDir)

		return
	}
	if *file == "" {
		fatal("MISSING_ARGUMENT", "--file is required")
	}

	doc, err := contract.LoadDocument(*file)
	if err != nil {
		fatalErr(err)
	}

	switch cmd {
	case "validate":
		// Structural validity and runnability are different questions: a
		// document can parse clean and still declare something this engine
		// cannot honour. Answering only the first would send an operator to
		// `run` for the same answer `validate` already had.
		if err := plan.Check(doc); err != nil {
			fatalErr(err)
		}
		if err := cdcserve.CheckCDC(doc); err != nil {
			fatalErr(err)
		}
		// The plan a batch run makes before it opens anything: every node's
		// schema, and the names its filters, HAVING and target quality rules
		// use. A document run would refuse is not called valid. A cdc
		// document has no plan; CheckCDC above checks the names its merges
		// read, as serve does.
		if !doc.HasCDC() {
			if _, err := plan.Build(doc, false); err != nil {
				fatalErr(err)
			}
		}
		// Egress, as run answers it, for a document that reveals: the
		// entries are read as the files state them, and nothing is resolved
		// or opened.
		var decisions []egress.Decision
		if doc.HasReveal() {
			var conns *contract.Connections
			if *connFile != "" {
				if conns, err = contract.LoadConnections(*connFile); err != nil {
					fatalErr(err)
				}
			}
			cats := readCatalogs(*catFile)
			if decisions, err = egress.Decide(doc, conns, cats, *egressFlag); err != nil {
				fatalEgress(err)
			}
			if err := egress.Check(doc, conns, cats, *egressFlag); err != nil {
				fatalEgress(err)
			}
		}
		fmt.Printf("%s is valid\n", doc.Pipeline.Name)
		for _, d := range decisions {
			fmt.Printf("  egress: %s: %s (%s)\n", d.Destination, d.Policy, d.Source)
		}

	case "plan":
		printPlan(doc)

	case "lineage":
		// Lineage reads the declaration; it needs neither a connection nor a run.
		printLineage(doc)

	case "run":
		if *connFile == "" {
			fatal("MISSING_ARGUMENT", "--connections-file is required to run")
		}
		switch *format {
		case "csv", "jsonl", "parquet":
		default:
			fatal("INVALID_FORMAT", fmt.Sprintf(
				"%q is not a landed file format; it is csv, jsonl or parquet", *format))
		}
		conns, err := contract.LoadConnections(*connFile)
		if err != nil {
			fatalErr(err)
		}
		cats := readCatalogs(*catFile)
		// Egress first, on the files as they state it: a revealed column bound
		// for a destination not stated on premises refuses the run before a
		// reference is resolved, a vault is asked or a source is opened.
		// Run answers it again with the resolved files, identically.
		// A refusal is the failed run result itself, printed like any
		// run's.
		if refused := runner.CheckEgress(doc, conns, cats, *egressFlag); refused != nil {
			if *manifestDir != "" {
				if err := writeManifest(*manifestDir, doc, refused, manifest.Options{
					CommitSha: *commitSha, DryRun: *dryRun,
				}); err != nil {
					fmt.Fprintf(os.Stderr, "warning: could not write manifest: %v\n", err)
				}
			}
			refused.Proxy = proxyenv.Record()
			out, _ := json.MarshalIndent(refused, "", "  ")
			fmt.Println(string(out))
			fmt.Fprintf(os.Stderr, "%s: %s\n", refused.Failure.Code, refused.Failure.Message)
			os.Exit(1)
		}
		// urlRef and propertiesRef resolve here, against every backend the
		// environment configures, so the file itself never holds a password.
		if err := conns.Resolve(context.Background(), secrets.FromEnv()); err != nil {
			fatalErr(err)
		}
		wh := *warehouse
		if wh == "" {
			wh = filepath.Join(".", "warehouse")
		}
		if cats != nil {
			// propertiesRef resolves here as a connection's does: the
			// catalogs file holds references, the process holds the values.
			if err := cats.Resolve(context.Background(), secrets.FromEnv()); err != nil {
				fatalErr(err)
			}
		}
		var shardBytes int64
		if *shardSize != "" {
			n, err := memory.ParseSize(*shardSize)
			if err != nil {
				fatal("INVALID_SHARD_SIZE", err.Error())
			}
			shardBytes = n
			if strings.TrimSpace(*memSize) == "" {
				// Without a budget nothing ever spills, so the shard size
				// would be read carefully and never used.
				fmt.Fprintln(os.Stderr,
					"warning: --shard-size does nothing without --memory; joins hold everything")
			}
		}

		budget := budgetFor(*memSize, *spillDir, *overBudget)
		// GC percentage and soft memory limit; see internal/memory/gcpolicy.go.
		memory.ApplyGCPolicy(budget.Allocated)
		sweepSpill(budget.Dir)
		// A heap profile nearest the run's peak, for a run whose RSS is the question.
		defer memory.StartPeakProfile(os.Getenv("ARTIO_MEMPROFILE"))()
		// A run told to stop must be able to stop: the context reaches the
		// database reads, so SIGINT or a pod's SIGTERM closes the cursors
		// instead of leaving them until the process is killed.
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		// The run id and start time are the collector's, so a watcher can tell
		// one run from the next on the same address; the runner's own id is
		// generated inside Run, which is later than a viewer may connect.
		var watcher *progress.Collector
		if *progressAddr != "" {
			watcher = progress.New("", doc.Pipeline.Name, time.Now())
			served, err := progress.Serve(ctx, *progressAddr, watcher, progress.Options{Every: *progressEvery, AllowOrigin: *progressOrigin})
			if err != nil {
				fatalErr(err)
			}
			// To stderr: stdout carries the run's own output, and a watcher's
			// address printed into it would end up in whatever consumes that.
			fmt.Fprintf(os.Stderr, "progress: http://%s/progress\n", served)
		}

		res, runErr := runner.Run(doc, runner.Options{
			Progress:        watcher,
			Connections:     conns,
			Catalogs:        cats,
			Params:          guards.Params(params),
			Warehouse:       wh,
			Format:          *format,
			DryRun:          *dryRun,
			Budget:          budget,
			JoinWorkers:     *joinWorkers,
			MergeWorkers:    *mergeWorkers,
			SourceReaders:   *sourceReaders,
			SkipBadRecords:  *skipBad,
			SkipBadFraction: *skipBadFraction,
			TargetWriters:   *targetWriters,
			ShardBytes:      shardBytes,
			Ctx:             ctx,
			Egress:          *egressFlag,
		})
		if *manifestDir != "" {
			if err := writeManifest(*manifestDir, doc, res, manifest.Options{
				CommitSha: *commitSha, DryRun: *dryRun,
			}); err != nil {
				fmt.Fprintf(os.Stderr, "warning: could not write manifest: %v\n", err)
			}
		}
		// A failed push is reported and does not change the run's outcome:
		// the data landed, the manifest is written, and a gateway that was
		// away for a minute is not a reason to report the load as failed.
		if *metricsPush != "" {
			if err := observe.Push(ctx, *metricsPush, res); err != nil {
				fmt.Fprintf(os.Stderr, "warning: metrics not pushed: %v\n", err)
			}
		}
		res.Proxy = proxyenv.Record()
		out, _ := json.MarshalIndent(res, "", "  ")
		fmt.Println(string(out))
		if runErr != nil {
			os.Exit(1)
		}

	case "serve", "stream", "replay", "cdc status":
		runCDC(cmd, doc, cdcFlags{
			budget:   budgetFor(*memSize, *spillDir, *overBudget),
			connFile: *connFile, catFile: *catFile, from: *from, batchRows: *batchRows,
			batchEvery: *batchEvery, queue: *queueDepth, listen: *progressAddr, origin: *progressOrigin, untilCaughtUp: *untilCaughtUp,
			params: guards.Params(params),
		})

	default:
		usage()
		os.Exit(2)
	}
}

// paramFlag collects repeated --param name=value flags.
type paramFlag map[string]string

func (p paramFlag) String() string { return fmt.Sprint(map[string]string(p)) }

func (p *paramFlag) Set(v string) error {
	name, value, found := strings.Cut(v, "=")
	if !found {
		return fmt.Errorf("expected name=value, got %q", v)
	}
	if *p == nil {
		*p = paramFlag{}
	}
	(*p)[name] = value
	return nil
}

func printPlan(doc *contract.Document) {
	fmt.Printf("pipeline %s (contract %s)\n", doc.Pipeline.Name, doc.Version)
	for _, b := range doc.Pipeline.Blocks {
		src := b.Source.Table
		if b.IsCDC() {
			src = b.Source.Driver + " " + b.Source.CDCTable()
		}
		if b.Source.Mode == "sql" {
			src = "(query)"
		}
		fmt.Printf("  read   %-12s %s:%s %s\n", b.Name, b.Source.Kind, b.Source.Connection, src)
		for _, c := range b.Columns {
			if !c.Keep {
				continue
			}
			t := ""
			if c.Transform != nil {
				t = " -> " + c.Transform.Fn + "()"
			}
			fmt.Printf("           %-16s %-10s%s\n", c.Output(), c.Type, t)
		}
	}
	for _, j := range doc.Pipeline.Joins {
		if j.Type == "passthrough" {
			fmt.Printf("  filter %-12s from %s %v\n", j.Name, j.Left, j.Filters)
		} else {
			fmt.Printf("  join   %-12s %s %s %s on %v\n", j.Name, j.Left, j.Type, j.Right, j.Using)
			if len(j.Filters) > 0 {
				fmt.Printf("           where %v\n", j.Filters)
			}
		}
		if j.Grouping() {
			names := make([]string, len(j.Aggregates))
			for i, a := range j.Aggregates {
				names[i] = fmt.Sprintf("%s(%s) as %s", a.Fn, a.Column,
					contract.Aggregate{Column: a.Column, Fn: a.Fn, Alias: a.Alias}.OutputName())
			}
			fmt.Printf("           group by %v -> %v\n", j.GroupBy, names)
			if len(j.Having) > 0 {
				fmt.Printf("           having %v\n", j.Having)
			}
		}
	}
	for _, t := range doc.Pipeline.Targets {
		if d := t.Deliver; d != nil {
			fmt.Printf("  deliver %-11s -> %s %s:%s (%s, staged then committed)\n", t.Block, d.Kind, d.Connection, d.Destination(), d.Mode)
			continue
		}
		fmt.Printf("  write  %-12s -> %s/%s (%s)\n", t.Block, t.Catalog, t.Table, t.Load.Mode)
	}
}

// printLineage emits the input and output dataset names. Matching an output
// name here to another pipeline's input name is what joins the graph, so the
// naming has to agree with the PySpark engine's exactly.
func printLineage(doc *contract.Document) {
	out, _ := json.MarshalIndent(lineage.Of(doc), "", "  ")
	fmt.Println(string(out))
}

// printLineageAcross emits the lineage of every pipeline document in a
// directory as one graph.
//
// One document answers "what does this read and write". Only the set answers
// "who else reads this table", which is the question that matters when a
// change is proposed, and the one a per-pipeline view cannot be made to
// answer however good it looks.
func printLineageAcross(dir string) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		fatal("UNREADABLE_DIRECTORY", err.Error())
	}
	docs := make([]*contract.Document, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		raw, err := os.ReadFile(path) // #nosec G304 G703 -- a *.json entry listed from the directory the operator passed; only read
		if err != nil {
			fatal("UNREADABLE_DOCUMENT", err.Error())
		}
		// A directory of pipelines usually has other JSON beside them —
		// connections, expectations, fixtures. Those are skipped, but a file
		// that means to be a pipeline document and is not one is an error:
		// silently omitting it would drop a pipeline out of the lineage graph
		// and leave a picture that looks complete.
		var probe struct {
			Pipeline *json.RawMessage `json:"pipeline"`
		}
		if err := json.Unmarshal(raw, &probe); err != nil || probe.Pipeline == nil {
			continue
		}
		doc, err := contract.Parse(raw)
		if err != nil {
			fatal("INVALID_DOCUMENT", fmt.Sprintf("%s: %v", path, err))
		}
		docs = append(docs, doc)
	}
	out, _ := json.MarshalIndent(lineage.Across(docs), "", "  ")
	fmt.Println(string(out))
}

// writeManifest writes the run as two files.
//
// `<runId>.json` is the manifest the control-plane API serves and the UI
// reads, in the shape schemas/run-manifest.schema.json defines — the same
// name and shape the archived engine writes, so one API can serve both.
//
// `<runId>.detail.json` is the engine's own Result: quality violations, merge
// accounting, rows read, joins that spilled. The schema sets
// additionalProperties false, so none of it can travel inside the manifest,
// and it is far too useful to drop on the floor for that.
func writeManifest(dir string, doc *contract.Document, res *runner.Result, opts manifest.Options) error {
	res.Proxy = proxyenv.Record()
	if err := os.MkdirAll(dir, 0o755); err != nil { // #nosec G301 G703 -- --manifest-dir: the operator's output directory for run manifests, which their tools read
		return err
	}
	raw, err := json.MarshalIndent(manifest.Build(doc, res, opts), "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, res.RunID+".json"), raw, 0o644); err != nil { // #nosec G306 G703 -- the run manifest, a public output; the directory is the operator's and the file name is the random run id from newRunID
		return err
	}

	detail, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return err
	}

	return os.WriteFile(filepath.Join(dir, res.RunID+".detail.json"), detail, 0o644) // #nosec G306 G703 -- the run detail beside the manifest; the directory is the operator's and the file name is the random run id from newRunID
}

// readCatalogs reads the catalogs file, or nothing when none is named.
// References are left unresolved.
func readCatalogs(path string) sources.Catalogs {
	if path == "" {
		return nil
	}
	raw, err := os.ReadFile(path) // #nosec G304 G703 -- path is --catalogs-file, the catalogs file the operator names on the command line; it is only read and parsed strictly
	if err != nil {
		fatalErr(err)
	}
	cats, err := sources.ParseCatalogs(raw)
	if err != nil {
		fatalErr(err)
	}
	return cats
}

func fatalEgress(err error) {
	code := egress.CodeRefused
	if e, ok := err.(*egress.Error); ok {
		code = e.Code
		if e.Pointer != "" {
			fatal(code, e.Pointer+": "+e.Message)
		}
	}
	fatal(code, err.Error())
}

func fatal(code, msg string) {
	fmt.Fprintf(os.Stderr, "%s: %s\n", code, msg)
	os.Exit(1)
}

func fatalErr(err error) {
	fmt.Fprintln(os.Stderr, err.Error())
	os.Exit(1)
}

func usage() {
	fmt.Fprintln(os.Stderr, `artio-etl — run a pipeline document without a JVM

  artio-etl validate --file p.json [--connections-file c.json] [--catalogs-file catalogs.json]
                     [--egress protected|permitted]
  artio-etl plan     --file p.json
  artio-etl lineage  --file p.json
  artio-etl lineage  --dir  pipelines/
  artio-etl run      --file p.json --connections-file connections.json \
                     --warehouse ./warehouse [--catalogs-file catalogs.json]
                     [--format csv|jsonl|parquet] [--manifest-dir m] [--dry-run] [--metrics-push url]
                     [--skip-bad-records N] [--skip-bad-fraction F] [--egress protected|permitted]
  artio-etl serve    <document> --connections-file connections.json --catalogs-file catalogs.json \\
                     [--progress-addr 127.0.0.1:8780] [--progress-origin url] [--batch-rows 10000] [--batch-interval 1s] [--queue 4]
                     (a document with a cdc block; alias: stream. GET /healthz, /metrics)
  artio-etl replay   <document> --from <offset|time> --connections-file ... --catalogs-file ...
  artio-etl cdc status <document> --catalogs-file catalogs.json
  artio-etl maintain <document | catalog table> --catalogs-file catalogs.json [--compact] [--expire]
                     [--target-file-size 128MiB] [--retention 7d] [--keep 3] [--dry-run]
                     (compact small files and drop dead delete files; expire old snapshots)
  artio-etl metrics --manifest <run manifest> --metrics-push <pushgateway url>`)
}

// budgetFor is the memory budget the flags state.
func budgetFor(size, spillDir string, overBudget bool) memory.Budget {
	policy := memory.Refuse
	if overBudget {
		policy = memory.Permit
	}
	budget, err := memory.ResolveWithPolicy(size, spillDir, policy)
	if err != nil {
		fatalErr(err)
	}
	return budget
}

// sweepSpill removes the spill files that killed runs left under dir. It is
// done before this run spills, and a failure is reported and not fatal.
func sweepSpill(dir string) {
	removed, err := spill.Sweep(dir)
	for _, d := range removed {
		fmt.Fprintf(os.Stderr, "artio-etl: removed %s, spill files of a run that was killed\n", d)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: spill files of an earlier run could not be removed: %v\n", err)
	}
}
