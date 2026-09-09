package runner

import (
	"fmt"
	"strings"

	"github.com/xogtatech/snook-etl/internal/contract"
	"github.com/xogtatech/snook-etl/internal/frame"
)

// The planner's side of a guarantee.
//
// A target states what it needs; this decides whether the pipeline as written
// delivers it, and refuses at plan time if not. Plan time is the point: the
// planner already computes every node's schema before anything is opened, so
// a pipeline that cannot keep its promise is refused before it has read a row
// from a database or written one to a lake.
//
// Every answer here is a refusal or nothing. A guarantee is not a thing the
// planner arranges — it does not switch a load mode to make one true, because
// an author who asked for a replayable target and got a silently different
// load mode would have neither what they asked for nor what they wrote.
func checkGuarantees(t contract.Target, fields []frame.Field) error {
	for _, g := range t.Guarantees {
		var err error
		switch g {
		case contract.GuaranteeExactNumbers:
			err = exactNumbers(fields)
		case contract.GuaranteeReplayable:
			err = replayable(t.Load)
		case contract.GuaranteeNoDeleteFiles:
			err = noDeleteFiles(t.Load)
		default:
			// contract.Validate refuses an unknown name, so reaching here
			// means a guarantee was added to the vocabulary and not to this
			// switch. Refusing is the only safe answer: the alternative is a
			// guarantee that is accepted and never checked.
			err = fmt.Errorf("this engine knows the name and has no answer for it")
		}
		if err != nil {
			return fmt.Errorf("target %s asks for %q and the pipeline does not deliver it: %w",
				t.Block, g, err)
		}
	}

	return nil
}

// exactNumbers: nothing approximate reaches the table.
//
// The engine grew an exact decimal type so that money is money, and none of
// that stops a pipeline pointing a float column at a table whose whole purpose
// is to be exact. A float is refused by name and by column, because "somewhere
// in this pipeline there is a double" is not something an author can act on.
func exactNumbers(fields []frame.Field) error {
	var approximate []string
	for _, f := range fields {
		if f.Kind == frame.KindFloat {
			approximate = append(approximate, f.Name)
		}
	}
	if len(approximate) == 0 {
		return nil
	}

	return fmt.Errorf("%s %s approximate; declare them decimal(p,s) in the source contract "+
		"or cast them before this target",
		strings.Join(approximate, ", "), plural(len(approximate), "is", "are"))
}

// replayable: running the target again leaves the same table.
//
// An overwrite replaces what it wrote and a keyed merge finds the rows it
// already wrote, so both are their own second run. An append is not: its rows
// go in again. Reruns are ordinary — a lost response, an operator retrying a
// failed day — so a target that cannot survive one is a target that cannot
// survive an ordinary Tuesday.
func replayable(load contract.Load) error {
	switch load.Mode {
	case "overwrite", "scd2", "upsert", "merge":
		return nil
	case "append":
		return fmt.Errorf("an append adds its rows again on a second run; " +
			"use overwrite (with an overwriteFilter to keep the other days) or a keyed merge")
	default:
		return fmt.Errorf("load mode %q is not one this engine can call replayable", load.Mode)
	}
}

// noDeleteFiles: the table holds data files only.
//
// Delete files need Iceberg format version 3. Unity Catalog will not hold them
// below it and refuses the whole table rather than the snapshot carrying them,
// because a replica replays the lineage from its beginning — so one cheap
// write strands a table in the cloud it was written in. A target that has to
// be replicable, or readable by an engine that reads to version 2, asks for
// this and gets copy-on-write.
func noDeleteFiles(load contract.Load) error {
	if strings.EqualFold(strings.TrimSpace(load.Strategy), "merge-on-read") {
		return fmt.Errorf("the load asks for merge-on-read, which writes delete files; " +
			"leave the strategy unset for copy-on-write")
	}

	return nil
}

func plural(n int, one, many string) string {
	if n == 1 {
		return one
	}

	return many
}
