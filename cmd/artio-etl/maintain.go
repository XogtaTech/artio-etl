package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/xogtatech/artio-ingest/artio-secrets"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/maintain"
	"github.com/xogtatech/artio-etl/internal/sources"

	"github.com/xogtatech/artio-ingest/artio-secrets/secretenv"
)

const maintainUsage = `artio-etl maintain <document | catalog table> --catalogs-file catalogs.json
                   [--compact] [--expire] [--target-file-size 128MiB] [--retention 7d] [--keep 3]
                   [--min-delete-files 1] [--dry-run] [--json]

  Rewrites a table's small data files, and the data files its delete files apply to,
  into files at the target size in one replace snapshot that also removes the delete
  files nothing applies to any more (--compact); and removes snapshots older than the
  retention, always leaving the current one and the --keep newest, together with the
  files only they referenced (--expire). With neither flag, both. --dry-run reports what
  would happen and changes nothing.

  A document maintains the iceberg target of every block; "catalog table" names one
  table (lake dim.customers).`

// runMaintain is `artio-etl maintain`. It parses its own arguments because its
// positionals and flags interleave (`maintain lake dim.t --compact`), which the
// shared flag set, built for one positional first, does not allow.
func runMaintain(args []string) {
	fs := flag.NewFlagSet("maintain", flag.ExitOnError)
	catFile := fs.String("catalogs-file", "", "catalogs file")
	doCompact := fs.Bool("compact", false, "rewrite small and delete-affected data files and remove dead delete files")
	doExpire := fs.Bool("expire", false, "expire old snapshots and delete the files only they referenced")
	target := fs.String("target-file-size", "128MiB", "size a rewritten file aims for")
	retention := fs.String("retention", "7d", "expire snapshots older than this")
	keep := fs.Int("keep", maintain.DefaultKeep, "expire never leaves fewer than this many of the newest snapshots")
	minDeletes := fs.Int("min-delete-files", 1, "rewrite a file of any size when this many delete files apply to it; -1 turns the trigger off")
	dry := fs.Bool("dry-run", false, "report what would happen and change nothing")
	asJSON := fs.Bool("json", false, "print the reports as JSON")
	attempts := fs.Int("max-attempts", 5, "how many times a rewrite starts over after a conflict")
	applySecretMode := secretenv.AddFlags(fs)
	var pos []string
	rest := args
	for {
		if err := fs.Parse(rest); err != nil {
			os.Exit(2)
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if err := applySecretMode(); err != nil {
		fmt.Fprintln(os.Stderr, "maintain:", err)
		os.Exit(2)
	}
	if len(pos) == 0 || len(pos) > 2 || *catFile == "" {
		fmt.Fprintln(os.Stderr, maintainUsage)
		os.Exit(2)
	}
	if !*doCompact && !*doExpire {
		*doCompact, *doExpire = true, true
	}
	size, err := contract.ParseSize(*target)
	if err != nil {
		fatalErr(err)
	}
	ret, err := contract.ParseDuration(*retention)
	if err != nil {
		fatalErr(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	raw, err := os.ReadFile(*catFile)
	if err != nil {
		fatalErr(err)
	}
	var cats sources.Catalogs
	if err := json.Unmarshal(raw, &cats); err != nil {
		fatal("MALFORMED_CATALOGS", err.Error())
	}
	if err := cats.Resolve(ctx, secrets.FromEnv()); err != nil {
		fatalErr(err)
	}

	type tableRef struct{ catalog, table string }
	var tables []tableRef
	switch len(pos) {
	case 2:
		tables = append(tables, tableRef{pos[0], pos[1]})
	case 1:
		doc, err := contract.LoadDocument(pos[0])
		if err != nil {
			fatalErr(err)
		}
		for _, t := range doc.Pipeline.Targets {
			if t.Format == "iceberg" && t.Catalog != "" && t.Table != "" {
				tables = append(tables, tableRef{t.Catalog, t.Table})
			}
		}
		if len(tables) == 0 {
			fatal("NO_ICEBERG_TARGET", "the document has no iceberg target with a catalog and a table")
		}
	}

	opts := maintain.Options{
		Policy:      maintain.Policy{Target: size, MinDeleteFiles: *minDeletes},
		Retention:   ret,
		Keep:        *keep,
		DryRun:      *dry,
		MaxAttempts: *attempts,
	}
	failed := false
	var reports []*maintain.Report
	for _, tr := range tables {
		cat, _, err := cats.OpenForWrite(ctx, tr.catalog)
		if err != nil {
			fatalErr(err)
		}
		rep, err := maintain.Run(ctx, cat, strings.Split(tr.table, "."), *doCompact, *doExpire, opts)
		reports = append(reports, rep)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", tr.table, err)
			failed = true
		}
	}
	if *asJSON {
		out, _ := json.MarshalIndent(reports, "", "  ")
		fmt.Println(string(out))
	} else {
		for _, r := range reports {
			fmt.Println(r.Summary())
			if *dry && r.Expire != nil {
				for _, f := range r.Expire.Files {
					fmt.Println("    would delete", f)
				}
			}
		}
	}
	if failed {
		os.Exit(1)
	}
}
