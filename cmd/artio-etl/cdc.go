package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/xogtatech/artio-ingest/artio-secrets"

	"github.com/xogtatech/artio-etl/internal/cdc"
	"github.com/xogtatech/artio-etl/internal/cdcserve"
	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/guards"
	"github.com/xogtatech/artio-etl/internal/memory"
	"github.com/xogtatech/artio-etl/internal/plan"
	"github.com/xogtatech/artio-etl/internal/runner"
	"github.com/xogtatech/artio-etl/internal/sources"
	"github.com/xogtatech/artio-etl/internal/spill"
)

type cdcFlags struct {
	connFile, catFile, from string
	batchRows, queue        int
	batchEvery              time.Duration
	listen, origin          string
	untilCaughtUp           bool
	params                  guards.Params
	budget                  memory.Budget
}

// runCDC is serve, stream, replay and cdc status: the commands for a document
// whose blocks read a change log.
func runCDC(cmd string, doc *contract.Document, f cdcFlags) {
	if !doc.HasCDC() {
		fatal(cdc.ErrNoCDCBlock, fmt.Sprintf("%s: the document has no cdc block; `artio-etl run` is the command for it", cmd))
	}
	// The document is checked as validate checks it before anything is read
	// or resolved: a refusal that needs no catalog, connection or secret is
	// given before a secrets backend is asked for one.
	if cmd != "cdc status" {
		if err := plan.Check(doc); err != nil {
			fatalErr(err)
		}
		if err := cdcserve.CheckCDC(doc); err != nil {
			fatalErr(err)
		}
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var cats sources.Catalogs
	if f.catFile == "" {
		fatal("MISSING_ARGUMENT", "--catalogs-file is required: a cdc block merges into an Iceberg table")
	}
	raw, err := os.ReadFile(f.catFile)
	if err != nil {
		fatalErr(err)
	}
	if cats, err = sources.ParseCatalogs(raw); err != nil {
		fatalErr(err)
	}
	if err := cats.Resolve(ctx, secrets.FromEnv()); err != nil {
		fatalErr(err)
	}
	opts := runner.Options{Catalogs: cats, Params: f.params, Ctx: ctx, Budget: f.budget}

	if cmd == "cdc status" {
		st, err := cdcserve.CDCStatus(ctx, doc, opts)
		if err != nil {
			fatalErr(err)
		}
		out, _ := json.MarshalIndent(st, "", "  ")
		fmt.Println(string(out))
		return
	}

	if f.connFile == "" {
		fatal("MISSING_ARGUMENT", "--connections-file is required to "+cmd)
	}
	conns, err := contract.LoadConnections(f.connFile)
	if err != nil {
		fatalErr(err)
	}
	if err := conns.Resolve(ctx, secrets.FromEnv()); err != nil {
		fatalErr(err)
	}
	opts.Connections = conns
	if cmd == "replay" && f.from == "" {
		fatal("MISSING_ARGUMENT", "replay needs --from <offset|time>")
	}
	if cmd != "replay" && f.from != "" {
		fatal("USAGE", "--from belongs to replay")
	}
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if !f.budget.Unbounded() {
		memory.ApplyGCPolicy(f.budget.Allocated)
	}
	removed, serr := spill.Sweep(f.budget.Dir)
	for _, d := range removed {
		log.Info("removed the spill files of a run that was killed", "dir", d)
	}
	if serr != nil {
		log.Warn("spill files of an earlier run could not be removed", "error", serr.Error())
	}
	err = cdcserve.Serve(ctx, doc, cdcserve.CDCOptions{
		Options:          opts,
		Batch:            cdc.BatchOptions{MaxRows: f.batchRows, MaxWait: f.batchEvery},
		QueueDepth:       f.queue,
		Listen:           f.listen,
		AllowOrigin:      f.origin,
		Log:              log,
		From:             f.from,
		ExitWhenCaughtUp: f.untilCaughtUp,
	})
	if err != nil {
		fatalErr(err)
	}
	log.Info("stopped")
}
