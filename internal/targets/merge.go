package targets

// Choosing how a merge is physically encoded, and why this one may be detected
// when the catalog's writability may not.
//
// A merge commits the same logical result two ways. Copy-on-write rewrites
// every data file holding a matched row, so the table afterwards is plain data
// files that any Iceberg reader can read. Merge-on-read writes an equality
// delete file beside the new rows instead, so the write touches only what the
// batch brings — and every reader must then know how to apply deletes.
//
// Upstream ADR 0004 refused to detect a target's capability and fall back,
// because merge and rewrite differ in atomicity and in whether cost scales with
// the batch or with the table; silently swapping them changes a guarantee
// nobody agreed to give up. This axis is not that one. Both encodings are a
// single atomic Iceberg commit and both scale with the batch. They differ in
// who pays and in what a reader must support.
//
// So this is detected, where catalog writability was not — because here there
// is a real signal to detect. A table's format version is recorded in its own
// metadata, and v1 cannot hold delete files at all: iceberg-go's equality
// delete writer refuses below v2 by construction. That is a positive fact read
// from the target, not the absence of an error.
//
// Two rules keep the detection honest:
//
//   - **It may narrow toward safety, never promote toward risk.** Copy-on-write
//     is the floor. Merge-on-read is reached only when the target supports it,
//     and, if named explicitly, is refused rather than quietly downgraded.
//   - **The choice is reported, never assumed.** Whichever encoding a write
//     used appears in the run manifest, the same way ADR 0004 made `rewrite`
//     report its atomicity rather than claim it.
//
// The residual risk is worth stating plainly, because detection cannot see it:
// a format version says the *table* may hold delete files. It does not say
// every *reader* of that table can apply them. Equality deletes are the least
// uniformly supported part of the Iceberg spec, so a deployment publishing to
// consumers of unknown vintage should pin `copy-on-write` and pay the rewrite.

import "fmt"

// Encoding is how a merge lands its result.
type Encoding string

const (
	// CopyOnWrite rewrites the data files holding matched rows. Readable by
	// anything that reads Iceberg at all.
	CopyOnWrite Encoding = "copy-on-write"
	// MergeOnRead writes an equality delete beside the new rows. Cheaper to
	// write, requires a reader that applies deletes, and obliges compaction.
	MergeOnRead Encoding = "merge-on-read"
)

// Strategy values a load spec may carry for the physical encoding.
const (
	// EncodingAuto is the default, and resolves to copy-on-write wherever
	// copy-on-write is possible. It is a name for "let the engine choose",
	// not a name for "the cheapest write".
	EncodingAuto = "auto"
	// EncodingCopyOnWrite pins copy-on-write regardless of support.
	EncodingCopyOnWrite = "copy-on-write"
	// EncodingMergeOnRead pins merge-on-read, and fails where unsupported.
	EncodingMergeOnRead = "merge-on-read"
)

// deleteFilesMinFormatVersion is the Iceberg format version at which a table
// can hold delete files. Below it, merge-on-read has nowhere to put them.
const deleteFilesMinFormatVersion = 2

// TargetCapability is what the target itself reports about what it can hold.
type TargetCapability struct {
	// FormatVersion is the table's Iceberg format version, from its metadata.
	FormatVersion int
}

// SupportsDeleteFiles reports whether the target can hold an equality delete.
func (c TargetCapability) SupportsDeleteFiles() bool {
	return c.FormatVersion >= deleteFilesMinFormatVersion
}

// SelectEncoding resolves the requested strategy against what the target
// supports.
//
// An empty request means auto, so a load spec that says nothing gets the
// safe-by-default behaviour rather than an error about a field it never set.
func SelectEncoding(requested string, cap TargetCapability) (Encoding, error) {
	switch requested {
	case "", EncodingAuto:
		// Copy-on-write is the standard, at every format version. It is
		// readable by anything that reads Iceberg, and it keeps the table
		// replicable: a catalog that will not accept delete files below
		// format version 3 — Unity Catalog is one — refuses the whole table
		// and not merely the snapshot that carries them, because a replica
		// replays the lineage from its beginning. One cheap write can strand
		// a table in one cloud forever, so cheapness is opt-in.
		return CopyOnWrite, nil

	case EncodingCopyOnWrite:
		// Always available: every format version holds data files.
		return CopyOnWrite, nil

	case EncodingMergeOnRead:
		if !cap.SupportsDeleteFiles() {
			// Refused, not downgraded. Copy-on-write would be correct and
			// readable, but it rewrites matched files — on a large table that
			// is a different cost by orders of magnitude, and an operator who
			// asked for merge-on-read is planning around the cheap one.
			return "", fmt.Errorf(
				"UNSUPPORTED_MERGE_ENCODING: merge-on-read needs a table at format version %d "+
					"or later to hold delete files; this table is v%d — raise the table's "+
					"format version or ask for %q",
				deleteFilesMinFormatVersion, cap.FormatVersion, EncodingCopyOnWrite)
		}
		return MergeOnRead, nil

	default:
		return "", fmt.Errorf(
			"UNSUPPORTED_MERGE_ENCODING: %q is not a merge encoding; it is %q, %q or %q",
			requested, EncodingAuto, EncodingCopyOnWrite, EncodingMergeOnRead)
	}
}
