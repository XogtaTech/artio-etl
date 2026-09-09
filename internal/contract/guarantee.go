package contract

import (
	"sort"
	"strings"
)

// What a pipeline may ask of its target, and what the planner answers.
//
// Everything else a target declares is an instruction: this load mode, this
// merge strategy, this catalog. A guarantee is the other direction — a
// property the author needs the table to have, with the planner deciding
// whether the instructions add up to it and refusing before a row is read if
// they do not.
//
// The three here are not a taxonomy. Each is a failure this platform actually
// had, which the author of a pipeline had no way to rule out:
//
//   - A money column reaching a table as a float. The engine grew exact
//     decimals for this, and nothing stopped a pipeline pointing an
//     approximate number at a table whose whole purpose was to be exact.
//   - A load that duplicates its own rows when it is run again. Reruns
//     happen — after a lost response, after an operator retries a failed day
//     — and an append is not the same table afterwards.
//   - A table a replica cannot hold. Delete files need format version 3,
//     Unity Catalog refuses them below it and rejects the whole table rather
//     than the snapshot, so one cheap write strands a table in one cloud.
//
// A guarantee this engine does not know is refused rather than ignored. A
// misspelled guarantee that silently does nothing is worse than none at all:
// the author believes the table is protected and it is not.
const (
	// GuaranteeExactNumbers: no approximate number reaches this target. Every
	// numeric column arriving here is an integer or an exact decimal.
	GuaranteeExactNumbers = "exact-numbers"

	// GuaranteeReplayable: running this target again leaves the same table.
	// The load must be one whose second run is the first run's answer —
	// an overwrite replaces what it wrote, a keyed merge finds the rows it
	// already wrote — rather than an append, which adds them again.
	GuaranteeReplayable = "replayable"

	// GuaranteeNoDeleteFiles: the table holds data files only, so an engine
	// reading to format version 2 can read it and a catalog that refuses
	// delete files can hold a replica of it.
	GuaranteeNoDeleteFiles = "no-delete-files"
)

// Guarantees lists what this engine can answer for, in a stable order, so a
// refusal can say what was available instead.
func Guarantees() []string {
	return []string{GuaranteeExactNumbers, GuaranteeNoDeleteFiles, GuaranteeReplayable}
}

// KnownGuarantee reports whether this engine has an answer for the named
// guarantee.
func KnownGuarantee(name string) bool {
	for _, g := range Guarantees() {
		if g == name {
			return true
		}
	}

	return false
}

// validateGuarantees refuses a name this engine cannot answer for, and a
// duplicate, which is a sign the author edited one line twice and expected
// two different things.
func validateGuarantees(target string, names []string) error {
	seen := map[string]bool{}
	for _, name := range names {
		n := strings.TrimSpace(name)
		switch {
		case n == "":
			return errAt("UNKNOWN_GUARANTEE", target, "an empty guarantee")
		case !KnownGuarantee(n):
			return errAt("UNKNOWN_GUARANTEE", target,
				"guarantee %q is not one this engine can answer for; it knows %s",
				n, strings.Join(Guarantees(), ", "))
		case seen[n]:
			return errAt("UNKNOWN_GUARANTEE", target, "guarantee %q is asked for twice", n)
		}
		seen[n] = true
	}

	return nil
}

// sortedGuarantees is the target's guarantees in a stable order, for messages.
func sortedGuarantees(names []string) []string {
	out := append([]string(nil), names...)
	sort.Strings(out)

	return out
}
