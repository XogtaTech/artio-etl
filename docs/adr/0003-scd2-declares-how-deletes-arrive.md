# 0003 — An scd2 load declares how deletes arrive, or says there are none

- **Status**: Accepted for this repository's contract (version 1.6). The
  PySpark engine's copy is unchanged and needs its own decision — see
  Consequences.
- **Date**: 2026-08-28
- **Depends on**: [ADR 0002](0002-merge-encoding-follows-the-target.md)
- **Affects**: `schemas/pipeline.schema.json` (`loadScd2`, version 1.6),
  `ui/src/state/pipeline.ts`, `ui/src/state/factories.ts`,
  `ui/src/state/editor.ts`, `ui/src/panels/Inspector.tsx`,
  `internal/contract`, `internal/runner/capability.go`
- **Patch as drafted**: [`docs/proposals/loadScd2.proposed.json`](../proposals/loadScd2.proposed.json) — kept as the fragment to hand the PySpark engine if it adopts 1.6

## Context

`internal/targets` now implements single-table SCD2 over Iceberg: close-and-
insert, soft deletes, deletion by absence, change detection, both merge
encodings. No document can reach any of it. `loadScd2` sets
`additionalProperties: false` and offers `mode`, `keys`, `trackedColumns`,
`effectiveFrom`, `effectiveTo` and `currentFlag` — so the two facts a
historized merge cannot proceed without are unsayable.

**The first is where a deletion gets recorded.** ADR 0002 made `deletedFlag`
mandatory: a table without the column leaves removing the row as the only way to
express a delete, which is the loss the whole retention model exists to prevent,
and adding the column later means rewriting the table.

**The second is how a deletion arrives**, and it is the one the contract most
needs to ask, because a batch does not reveal it. In practice there are exactly
three cases, and a decade of operating these loads turns up the first two far
more often than the literature suggests:

- the source sends an **explicit delete event**, carrying an operation code;
- the record **stops appearing in a full snapshot**, and its absence is the
  entire signal;
- the source is a delta that **never deletes**.

Nothing in the data distinguishes them. A batch of rows looks identical whether
it is a delta or a snapshot, and the consequence of guessing is not symmetric:

| assumed | actually | result |
|---|---|---|
| snapshot | delta | **every key the batch omits is closed** — near-total deletion |
| delta | snapshot | deletes never detected; rows stay open forever |

The first is catastrophic and silent. That asymmetry is why the engine defaults
to `delta` internally, and why the contract should not have a default at all: at
authoring time the answer is known, and the only bad outcome is nobody being
asked.

`deleteMode: "soft"` in `loadCdc` is not a precedent to follow here. It is
declared in the schema and never read — upstream's `cdc.py` parses it, stores
it, and always emits `WHEN MATCHED ... THEN DELETE`. A field nobody reads is how
this gap was reached.

## Decision

`loadScd2` gains two required properties.

**`deletedFlag`** — the target metadata column marking a version closed by a
deletion rather than superseded by a newer one.

**`deletes`** — a closed object, discriminated on `detectedBy`, following
upstream ADR 0001's if/then convention so a failure stays attached to the case
the author chose:

```json
{ "mode": "scd2",
  "keys": ["cust_id"],
  "trackedColumns": ["city", "segment"],
  "effectiveFrom": "changed_at",
  "effectiveTo": "effective_to",
  "currentFlag": "is_current",
  "deletedFlag": "is_deleted",
  "deletes": { "detectedBy": "operation",
               "operationColumn": "op", "codes": ["D", "delete"] } }
```

- **`operation`** requires `operationColumn` and `codes`.
- **`absence`** requires `snapshotAtParameter`, and declares the batch a full
  snapshot: a key missing from it has been deleted.
- **`none`** takes nothing further, and is the author stating that this source
  does not delete — an affirmation rather than a silence.

**`absence` names a run parameter, not a column.** A key deleted by absence has
no incoming row, so there is no `effectiveFrom` to close it at. Taking the
instant from the batch's rows fails exactly when it matters most: an empty
snapshot means everything was deleted, and has no row to read it from. The
parameter travels through the `--param` plumbing that already exists and that
guards already consume, so this needs no string interpolation — which is
fortunate, since `${name}` is documented in the schema and implemented nowhere.

**`operation` and `absence` are mutually exclusive**, deliberately. A full
snapshot expresses deletion by omitting the record, so delete codes inside one
are contradictory. If a real source turns out to do both, it becomes a fourth
case rather than a loosening of these three.

## Alternatives considered

- **Default `deletes.detectedBy` to `none`.** Turns "nobody was asked" into
  "the source never deletes", which is the silence this record exists to end.
- **Infer completeness from the batch** — row count against the target, a
  heuristic on batch size. Both are guesses at a fact the author knows, and the
  wrong guess deletes a dimension.
- **Put completeness on the block rather than the load.** Defensible: it is a
  property of the source. But its only consequence is what absence means, and
  splitting the delete story across two places is how one half gets set and the
  other forgotten.
- **Reuse `loadCdc`'s `operationColumn`/`operations`/`deleteMode`.** Closer to
  the existing shape, and it inherits a field nobody implements. SCD2 and CDC
  answer different questions about the same event; sharing the spelling would
  imply they share semantics.
- **Keep it Go-side only**, outside the load spec. Forks the contract quietly —
  the failure the roadmap rejects lambda syntax over.

## Where the contract actually lives

This was drafted as a change to the PySpark engine's schema. It is not one.
`schemas/` in **this** repository is what the UI validates against — `@schemas`
resolves to `../schemas` — and it has already diverged from upstream, carrying
`filters` for source pushdown and `window` for window functions, both features
this engine shipped first. `schemas/README.md` states the arrangement: the UI
and the engine validate against the same files, so they cannot drift silently.

So the version bump belongs here, and follows the existing discipline: **1.6**,
with a row in the README's table, claimed only by documents that use it. The
version pattern was widened to `^1\.[0-6]$` in passing — it read `^1\.[0-4]$`
while its own description already documented 1.5, so an Iceberg-source document
could not have declared the version it needed.

**The designer has to ask, so the UI asks.** A document is authored in the
block canvas, not by hand, so a required field with no control behind it is a
UI that emits invalid documents. The scd2 panel now asks for the deleted flag
and then, in one selector, how deletions arrive — an operation code, absence
from a full snapshot, or never. Choosing absence carries a warning that every
run must then be the whole population, because that is the setting whose
misuse closes a dimension.

The union is exclusive rather than merely additive: each case forbids the
others' fields. Without that, switching detection in the panel could leave the
previous case's columns behind, and `load`'s own description — "each variant
carries only its own fields" — would be untrue of its newest member.

## Consequences

- **The PySpark engine's schema is untouched**, so nothing there breaks today.
  Adopting 1.6 upstream is a separate decision, and the honest form of it is a
  typed refusal: that engine hard-deletes and has no notion of absence.
- **If it does adopt them, it sees fields it does not implement.** It should
  therefore **refuse `deletes.detectedBy`
  of `absence`, and refuse `deletedFlag`, with a typed error naming the
  feature** — the same capability refusal this engine performs, pointed the
  other way for the first time. Silently accepting them would give one document
  two different histories depending on where it ran.
- A document that names them is portable in the sense that matters: both
  engines agree about what it means, and one says plainly that it cannot do it.
- `internal/contract` gains the fields; `capability.go` can then stop refusing
  `scd2` outright and refuse only what is genuinely unsupported — a catalog not
  declared writable, or a merge encoding the target cannot hold.
- Existing `scd2` documents become invalid, because both properties are
  required. There are two in the e2e suite (`customer_scd2`, `orders_cdc`) and
  neither runs on this engine today, so the migration is two files and a
  decision about what each source actually does — which is the question this
  record says should have been asked when they were written.

## Update, 2026-11-04

The PySpark engine now implements `detectedBy: operation` (and cdc `deleteMode:
soft`) with this engine's semantics, found by the Iceberg differential in
`scripts/engine_diff.py` (docs/PARITY.md section 17). `absence` remains a typed
refusal there.
