# 0002 — A merge's encoding is chosen by the target, and reported

- **Status**: Superseded in part (2026-09-07) — see the note below
- **Date**: 2026-08-28
- **Depends on**: [ADR 0001](0001-iceberg-writes-without-spark.md), which
  enabled both encodings and deferred this choice; upstream `etl-engine`
  ADR 0004, whose `merge`/`rewrite` axis this does not touch
- **Affects**: `internal/targets/merge.go`, `internal/targets/iceberg.go`

> **Superseded: the default is copy-on-write at every format version.** Since
> 2026-09-07 `SelectEncoding` in `internal/targets/merge.go` resolves `auto`
> (and an empty request) to copy-on-write whatever the table's format version,
> because a catalog that will not accept delete files below format version 3
> (Unity Catalog is one) refuses the whole table, not just the snapshot that
> carries them. Merge-on-read runs only when a document names it, and is still
> refused, not downgraded, on a table below v2. The decision below, that `auto`
> picks merge-on-read on v2 or later, is kept as it was written; the code is the
> authority.

## Context

ADR 0001 wired copy-on-write and merge-on-read and picked neither, saying the
choice needed a workload behind it. The workload argument turns out to be the
wrong frame. The two encodings do not differ in what they compute:

- **copy-on-write** overwrites the rows whose keys the batch carries. Iceberg
  rewrites the data files those keys live in, so the table afterwards is data
  files only and every Iceberg reader can read it.
- **merge-on-read** writes the batch plus an equality delete on the merge keys.
  Nothing is rewritten, so the write costs what the batch costs — and every
  reader must now apply deletes, and someone must compact.

Both are one atomic commit and both scale with the batch. What separates them is
**whether the target can hold a delete file at all**: Iceberg format version 1
cannot, and `iceberg-go`'s equality delete writer refuses below v2 by
construction. That is a fact recorded in the target's own metadata.

This is why detecting here is legitimate where ADR 0001 refused to detect
catalog writability. There, the failure mode was a platform that accepts a write
and ignores it — no reliable negative signal exists, so only a declaration can
be trusted. Here the signal is positive, in-band and read from the table.

Upstream ADR 0004's refusal to detect is also not in tension with this. That
record governs `merge` versus `rewrite`, which differ in atomicity and in
whether cost scales with the batch or the whole table; swapping them silently
surrenders a guarantee. This axis surrenders no guarantee.

## Decision

**`auto` is the default and reads the target's format version: v2 or later gets
merge-on-read, v1 gets copy-on-write.** An explicit `copy-on-write` or
`merge-on-read` is honoured as written.

Two rules keep the detection from becoming a silent fallback:

- **Detection may narrow toward safety, never promote toward risk.**
  Copy-on-write is the floor and is available at every format version.
- **An explicit `merge-on-read` on a v1 table is refused, not downgraded.**
  Copy-on-write would be correct and readable, but it rewrites matched files;
  on a large dimension that is a different cost by orders of magnitude, and an
  operator who named the cheap encoding is planning around its cost, not its
  spelling. This is ADR 0004's reasoning applied to the one case where the
  fallback would actually cost something.

**The encoding used is reported in the result** (`MergeResult.Encoding`,
alongside the `FormatVersion` that selected it), so a choice made by detection
is never invisible. This mirrors ADR 0004 making `rewrite` report its atomicity
rather than claim it.

## Alternatives considered

- **Pick one encoding.** Copy-on-write only gives up the cheap write that makes
  frequent merges affordable; merge-on-read only excludes every v1 table and
  every reader that cannot apply deletes.
- **Detect and downgrade an explicit merge-on-read.** Convenient, and it hides
  a cost change of orders of magnitude behind a success.
- **Default to copy-on-write and require opting in to merge-on-read.** Safer for
  unknown readers, and the position to take if the residual risk below turns
  real. Rejected for now because the default should be the cheap correct one on
  a modern table, and because the encoding is reported.

## Consequences

- A document's result does not depend on which encoding ran.
  `TestBothEncodingsProduceTheSameTable` merges the same batch into a v1 and a
  v2 table and asserts both against one expected table, rather than each
  against its own.
- **The residual risk detection cannot see:** a format version says the *table*
  may hold delete files. It does not say every *reader* of that table applies
  them, and equality deletes are the least uniformly supported part of the
  spec. A deployment publishing to consumers of unknown vintage should pin
  `copy-on-write`. This is the one thing an operator still has to know.
- **Merge-on-read obliges compaction.** Delete files accumulate and readers pay
  for them. `RewriteDataFiles` exists in the dependency; scheduling it does not.
- **Ordering inside a merge-on-read commit is load-bearing.** An equality delete
  applies to every data file with a lower sequence number, so appending the new
  rows before committing the delete makes the merge erase what it just wrote and
  report success. The delta commits first; the append lands above it. This was a
  real bug, caught by the cross-encoding test rather than by review.
- Merge keys are int, string or bool. Float is refused for the reason the join's
  fast path refuses it, and date/timestamp are refused pending a round-trip test
  of the frame's microsecond storage against Iceberg's own literals — a key
  silently off by a factor of a thousand would supersede nothing.

## Addendum, 2026-08-28: retention is declared, and history is not deletable

The first cut of this merge was a type-1 upsert and was destructive on any
historized table. `keyFilter` built `cust_id = 2`, which matches **every version
of that key**, not the open one — so a merge into a dimension that already held
history overwrote the closed rows and reported success. Demonstrated against a
real table: seeding `1=London/true`, `2=Paris/false`, `2=Lyon/true` and merging
one row for `cust_id 2` left `[1=London/true, 2=Nice/true]`. Both the closed
version and the open one were gone.

Under merge-on-read that is worse than it first looks. The equality delete only
supersedes the rows; it is **compaction** that makes the loss unrecoverable, so
the damage is silent at write time and permanent later.

Two changes:

- **`MergeSpec.Retention` is required, with no default** — `"historized"` or
  `"replace"`. The destructive reading cannot be reached by leaving a field out,
  which is the only arrangement under which "incomplete, never quietly wrong"
  holds for a write that cannot be undone.
- **A historized merge supersedes only the open row.** Copy-on-write ANDs the
  key filter with `currentFlag = true` (or `effectiveTo IS NULL`);
  merge-on-read adds the current flag to the equality columns and synthesises
  it true, since the incoming batch has no opinion about the flag on the rows it
  supersedes. Merge-on-read therefore needs a `currentFlag` — an equality delete
  matches values, and "the row whose end date is null" is not one; a table
  carrying only an end date can still merge under copy-on-write.

**Close-and-insert completes it, and is what makes compaction safe.**
Superseding the open row alone discards the values it held. Reading it first and
re-emitting it — same values, current flag cleared, end date set to when the
incoming version starts — turns the old version into an ordinary data row that
stands on its own. The original may then be superseded and compacted away,
because nothing unique to it remains there. Compaction is not a threat to
history; the read is what removes the threat.

So a changed key writes two rows where a replace wrote one:

    (2, Lyon, is_current=true,  effective_to=null)   read, then superseded
    (2, Lyon, is_current=false, effective_to=T)      re-emitted, keeps the past
    (2, Nice, is_current=true,  effective_to=null)   the incoming version

`effectiveTo` is taken per key from the incoming row's `effectiveFrom`, not from
a single run timestamp, so a batch touching many keys closes each at its own
instant and the two versions meet without a gap or an overlap. A key with no
open row is an insert and closes nothing. The read is the scoped predicate
already built here, so it fetches the open rows for the batch's keys rather than
the table, and `MergeResult.RowsClosed` reports how much history was preserved.

`sources.ScanTable` was exported for it: the merge reads a table it is about to
write, and doing that through the same Arrow-to-frame conversion the source read
uses means a merge and a read cannot disagree about a type or a null.

**A deletion is a flag, and the flag is mandatory.** `deleteMode: "soft"` is in
the contract with no reference implementation behind it: upstream's `cdc.py`
parses `delete_mode`, stores it, and never reads it — its merge always emits
`WHEN MATCHED ... THEN DELETE`. So there was nothing to match, and these
semantics are defined here.

A delete closes the key's open version, sets `effectiveTo`, and marks that
version with `deletedFlag`. No open version replaces it, and nothing is removed.
Every value the row held is still in the table; the deletion is a fact recorded
*on* the row rather than an absence where the row used to be.

The flag also carries information a bare close cannot: a version ended by an
update and one ended by a deletion are both closed rows, and the flag is the
only thing separating them. Earlier history is left unmarked — it records which
version the deletion ended, not that the key ever died.

**`deletedFlag` is required on every historized merge, including batches that
carry no deletes.** A dimension acquires a delete eventually, and a table
without the column leaves removing the row as the only way to express one —
which is the loss this whole model exists to prevent. Adding the column later
means rewriting the table, so the cost of requiring it up front is a column and
the cost of not requiring it is a migration.

A delete for a key with no open row is counted, never failed: replaying a delete
must stay harmless. That asymmetry is upstream's, recorded there as
`missingDeletes`, and `MergeResult` reports it the same way alongside
`RowsClosed` and `RowsDeleted`.

## Addendum: how a delete actually arrives

Deletes reach a warehouse two ways in practice, and only one of them is an
event. Either the source sends an explicit delete operation, or **the record
simply stops appearing in a full snapshot**. The second is the commoner of the
two and was unhandled: a key that vanished stayed open forever, because a merge
scoped to the batch's keys never looks at the keys the batch omits.

So a merge declares its **completeness**, and it decides what absence means:

- **`delta`** (the default) — a partial batch. A key it does not mention is a
  key it says nothing about, and the key's open row stands.
- **`snapshot`** — the whole population as of an instant. A key absent from it
  has been deleted at the source, and is closed and marked.

Declared, never inferred, and this one has the most spectacular failure of any
in these records: a delta read as a snapshot **closes every key it does not
mention**, which for an incremental batch is nearly the whole dimension. The
opposite error only misses deletes. `delta` is therefore the default, and
`snapshot` an explicit opt-in — the safe direction is the lazy one.

A snapshot must also carry `SnapshotAt`. A key deleted by absence has no
incoming row, so there is no `effectiveFrom` to close it at; the snapshot's own
instant is the only defensible end date.

**This is the one read no pushdown can bound.** Finding what is *not* there
means reading every open row: absence cannot be expressed as a predicate. ADR
0001 argued the target read would be pruned by the merge keys, and for a delta
it is. For a snapshot the full open-row scan is the floor, and that is a
property of the question, not a gap in the optimiser.

**Change detection had to come with it.** Without comparing tracked columns, a
snapshot source closes and reopens every key on every run, so a year of daily
loads leaves a year of identical versions. `TrackedColumns` names the columns
whose change opens a version; empty means every non-metadata column. Comparison
is null-safe — a value that becomes null, or stops being null, is a change —
and the columns the merge maintains are never compared, or the open row's null
end date would make every row look changed.

An unchanged key is left strictly alone: not superseded, and therefore not in
the overwrite filter either. That is load-bearing under copy-on-write, where a
filter matching a row nothing replaces would simply remove it.

`MergeResult` reports `absentDeletes` and `rowsUnchanged` beside the rest, so a
snapshot run says how many keys went silent and how many it decided not to
touch.

**Still open:** late-arriving rows, whose `effectiveFrom` precedes the open
interval, must split history rather than close it — a merge against arbitrary
versions rather than current ones. Refused rather than approximated.
