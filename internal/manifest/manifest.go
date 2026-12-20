// Package manifest renders a run as the record the control plane serves.
//
// The engine's own runner.Result is a superset shaped for the engine's
// convenience; schemas/run-manifest.schema.json is the contract the API and
// the UI are written against, and the archived PySpark engine emits it. This
// package is the translation, and it exists because the engine used to skip
// it — writeManifest marshalled Result directly, which failed the schema on
// every axis and reached the UI as `pipeline.commitSha` on a string.
//
// What Result carries and the schema has no room for — quality violations,
// merge accounting, rows read, joins that spilled — is not dropped. The
// schema sets additionalProperties false, so it cannot ride along in the
// manifest; it is written beside it as the run's detail file instead.
package manifest

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-etl/internal/contract"
	"github.com/xogtatech/artio-etl/internal/deliver"
	"github.com/xogtatech/artio-etl/internal/runner"
)

// Version is the only manifestVersion this engine writes.
const Version = "1.0"

// Manifest is one run, in the shape the schema defines. Field order follows
// the schema so the two can be read side by side.
type Manifest struct {
	ManifestVersion string            `json:"manifestVersion"`
	RunID           string            `json:"runId"`
	Pipeline        PipelineRef       `json:"pipeline"`
	Mode            string            `json:"mode"`
	Status          string            `json:"status"`
	StartedAt       string            `json:"startedAt"`
	FinishedAt      *string           `json:"finishedAt"`
	Parameters      map[string]string `json:"parameters,omitempty"`
	Targets         []Target          `json:"targets,omitempty"`
	Error           *Error            `json:"error,omitempty"`
}

// PipelineRef pins a run to a pipeline at a commit.
type PipelineRef struct {
	Name string `json:"name"`
	// CommitSha is "local" for a run against a working copy. The schema says
	// what that means and this engine takes it literally: a run whose commit
	// was not supplied must not be mistaken for a reproducible one.
	CommitSha string `json:"commitSha"`
}

// Target is one write the run performed.
type Target struct {
	Block       string `json:"block"`
	Table       string `json:"table"`
	Catalog     string `json:"catalog,omitempty"`
	Format      string `json:"format,omitempty"`
	Mode        string `json:"mode"`
	Status      string `json:"status"`
	RowsWritten *int   `json:"rowsWritten,omitempty"`
}

// Error is the typed failure a run ended with.
type Error struct {
	Code      string `json:"code"`
	Stage     string `json:"stage"`
	Message   string `json:"message"`
	Path      string `json:"path,omitempty"`
	Retryable bool   `json:"retryable"`
}

// Options carries what the run knows and the Result does not.
type Options struct {
	// CommitSha the document was read at; empty means "local".
	CommitSha string
	// DryRun distinguishes the schema's two modes.
	DryRun bool
	// Parameters the run was given. Recorded because a run that cannot be
	// told what it was parameterised with cannot be reproduced.
	Parameters map[string]string
}

// Build renders the manifest for a finished run.
func Build(doc *contract.Document, res *runner.Result, opts Options) Manifest {
	commit := opts.CommitSha
	if commit == "" {
		commit = "local"
	}
	mode := "run"
	if opts.DryRun {
		mode = "dry-run"
	}

	m := Manifest{
		ManifestVersion: Version,
		RunID:           res.RunID,
		Pipeline:        PipelineRef{Name: res.Pipeline, CommitSha: commit},
		Mode:            mode,
		Status:          res.Status,
		StartedAt:       res.StartedAt,
		FinishedAt:      finishedAt(res),
		Parameters:      opts.Parameters,
		Targets:         buildTargets(doc, res),
	}
	if res.Failure != nil {
		m.Error = &Error{
			Code:      res.Failure.Code,
			Stage:     stageOf(res.Failure.Code),
			Message:   res.Failure.Message,
			Path:      res.Failure.Pointer,
			Retryable: res.Failure.Retryable,
		}
	}

	return m
}

// finishedAt is the start plus the measured duration. A run still in flight
// has none, and the schema spells that as null rather than by omission.
func finishedAt(res *runner.Result) *string {
	if res.Status == "running" {
		return nil
	}
	started, err := time.Parse("2006-01-02T15:04:05.000Z", res.StartedAt)
	if err != nil {
		return nil
	}
	var ms int64
	if _, err := fmt.Sscanf(res.Duration, "%d", &ms); err != nil {
		return nil
	}
	at := started.Add(time.Duration(ms) * time.Millisecond).UTC().Format("2006-01-02T15:04:05.000Z")

	return &at
}

// buildTargets pairs what was written with what the document declared.
//
// Result records a write by table, and the schema wants the block that fed it
// — which only the document knows. A declared target with no write is
// reported skipped rather than omitted: "this target did not run" is the
// thing a reader is looking for, and an absent row says it much more quietly
// than a present one.
func buildTargets(doc *contract.Document, res *runner.Result) []Target {
	written := map[string]int{}
	for _, w := range res.Targets {
		written[w.Table] = w.RowCount
	}
	// A failure names where it happened with a JSON pointer into the document,
	// so the target that failed is identified by its index rather than by its
	// table: two targets may write the same table in different modes, and the
	// pointer is what the engine actually knows.
	failedIndex := -1
	if res.Failure != nil && res.Status == "failed" {
		if rest, ok := strings.CutPrefix(res.Failure.Pointer, "/pipeline/targets/"); ok {
			if n, err := strconv.Atoi(rest); err == nil {
				failedIndex = n
			}
		}
	}

	delivered := map[int]deliver.Delivered{}
	for _, d := range res.Deliveries {
		delivered[d.Target] = d
	}
	out := make([]Target, 0, len(doc.Pipeline.Targets))
	for i, t := range doc.Pipeline.Targets {
		if t.IsDelivery() {
			out = append(out, deliveryTarget(i, t, delivered, failedIndex))
			continue
		}
		entry := Target{
			Block:   t.Block,
			Table:   t.Table,
			Catalog: t.Catalog,
			Mode:    t.Load.Mode,
			Status:  "skipped",
		}
		if t.Format == "iceberg" || t.Format == "delta" {
			entry.Format = t.Format
		}
		if rows, ok := written[t.Table]; ok {
			entry.Status = "succeeded"
			count := rows
			entry.RowsWritten = &count
		} else if i == failedIndex {
			entry.Status = "failed"
		}
		out = append(out, entry)
	}

	return out
}

// deliveryTarget is a delivery (contract 1.13) as the manifest's target
// entry. The table is the delivery's label, deliver:<connection>/<destination>;
// the manifest's mode vocabulary has append and overwrite, so a replace is an
// overwrite and a create or a kafka delivery an append. It succeeded only
// when it was committed. A commit whose outcome is unknown is not a success
// (the run's error says DELIVERY_COMMIT_UNKNOWN and the result's delivery
// says commit_unknown).
func deliveryTarget(i int, t contract.Target, delivered map[int]deliver.Delivered, failedIndex int) Target {
	mode := "append"
	if t.Deliver.Mode == "replace" {
		mode = "overwrite"
	}
	entry := Target{Block: t.Block, Table: t.Label(), Mode: mode, Status: "skipped"}
	d, ok := delivered[i]
	if ok && d.Destination != "" {
		// The destination as delivered, its ${param} expanded.
		entry.Table = "deliver:" + d.Connection + "/" + d.Destination
	}
	switch {
	case ok && d.Status == deliver.StatusCommitted:
		entry.Status = "succeeded"
		rows := int(d.RowCount)
		entry.RowsWritten = &rows
	case ok && (d.Status == deliver.StatusAborted || d.Status == deliver.StatusCommitUnknown), i == failedIndex:
		entry.Status = "failed"
	}
	return entry
}

// stageOf classifies a failure into the schema's stages.
//
// The engine carries a code and this maps it, rather than the runner carrying
// a second field that could disagree with the first. Anything unrecognised is
// runtime, which is where an unclassified failure did in fact happen: the run
// had started.
func stageOf(code string) string {
	switch code {
	case "INVALID_DOCUMENT", "MALFORMED_DOCUMENT", "UNSUPPORTED_VERSION":
		return "parse"
	case "UNKNOWN_BLOCK", "UNKNOWN_COLUMN", "DUPLICATE_NAME", "INVALID_REFERENCE":
		return "structural"
	case "UNSUPPORTED_TRANSFORM", "UNSUPPORTED_LOAD_MODE", "INVALID_EXPRESSION":
		return "semantic"
	case "UNKNOWN_FUNCTION", "UNKNOWN_CATALOG", "UNSUPPORTED_CATALOG":
		return "registry"
	case "UNKNOWN_CONNECTION", "CONNECTION_UNAVAILABLE", "MISSING_CREDENTIAL":
		return "resolution"
	default:
		return "runtime"
	}
}
