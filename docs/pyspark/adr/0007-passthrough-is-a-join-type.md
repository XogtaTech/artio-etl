# 0007 — A passthrough is a join type, not a new node kind

- **Status**: Accepted
- **Date**: 2026-07-31
- **Note**: first written with the type named `filter` and renamed the same day,
  before any release or dependent document. This directory's rule is to
  supersede rather than rewrite an accepted record; that rule protects decisions
  others have relied on, and there were none — a second record for one decision
  made in one sitting would have been noise. Anything after this gets an 0008.
- **Affects**: `schemas/pipeline.schema.json` (version 1.3),
  `engine/src/etl_engine/models.py`, `interpreter/execute.py`,
  `validation/semantic.py`, `lineage.py`, `ui/`

## Context

Row-level routing — the same source split by a predicate into two destinations —
was already expressible, by pointing a `semi` join at one dataframe on both
sides and hanging the predicate off its `filters`:

```json
{"name": "df_us", "left": "df_src", "right": "df_src", "type": "semi",
 "using": ["id"], "filters": ["region = 'US'"]}
```

It works, and it is a trap. `semi` keeps left rows that find a match, and a
match is a join on a key — so a row whose key is null matches nothing and
disappears. Run against five rows with one null key, that pipeline routes four
and reports success. It also pays for a join to do a filter's work.

The pattern only exists because `filters` lived on the join node and nowhere
else, so an author who wanted a predicate had to manufacture a join to hang it
on. That is a contract gap being worked around, and the workaround silently
loses data.

## Decision

`joins` gains `"type": "passthrough"`: one input, no keys, one or more
predicates. It is named for its shape — rows pass through, minus the ones the
predicates exclude — rather than for `filter`, which would sit in a list of join
kinds reading as though it were one.

```json
{"name": "df_us", "left": "df_src", "type": "passthrough", "filters": ["region = 'US'"]}
```

`right` and `using` are absent — the schema forbids them on this type rather
than ignoring them, so a document cannot carry a right-hand side that does
nothing. `filters` becomes required, because a passthrough with no predicate is
an alias with a misleading name.

**In `joins` rather than a new top-level array.** `joins` is not really a list
of joins; it is the list of dataframes derived from other dataframes, which is
why targets, guards, quality rules and lineage all treat a join output exactly
like a block output. A passthrough derives one. A second array would add a plan
node kind, a canvas node type, a reducer branch, and — worst — a second place to
look when answering "where does `df_us` come from", all to carry a predicate
list the join node already carries.

The name still reads oddly inside `joins` the first time. That is a smaller cost
than splitting the derivation graph across two arrays, and the alternative names
for the array (`derived`, `transforms`) would mean renaming a field every
existing pipeline uses.

## Alternatives considered

- **Keep the self-join pattern.** Rejected on the null-key result above. A
  construct that quietly drops rows is exactly what this contract exists to
  prevent — the same failure shape as the Cobrix RDW default (ADR notes in
  `sources/cobrix.py`).
- **`filters` on blocks.** Does not solve routing: two filtered outputs from one
  source would need two blocks reading the same path, so the source is read
  twice, and the two reads can drift apart in their column lists.
- **`filters` on targets.** Smaller, and strictly less useful: it produces no
  named dataframe, so the filtered rows cannot be joined, quality-gated, guarded
  or counted downstream, and the same predicate cannot be shared by two targets.
  A passthrough can be written to a target *and* read by something else.
- **A `where` clause on the source SQL.** Only works for database sources, and
  pushes the routing rule into a string the validator cannot reason about.

## Consequences

- `JoinSpec.right` becomes optional, and every consumer that assumed two inputs
  now asks the node: `JoinSpec.inputs` returns one name or two. Planning,
  cycle detection, column resolution, lineage and the canvas all go through it,
  so arity lives in one place instead of six.
- A passthrough's output columns are its input's, unchanged — it can never
  produce an ambiguous column, so that check does not apply to it.
- Lineage records a passthrough's predicates as INDIRECT influence on the output,
  which is what they are: they decide which rows survive without contributing a
  value. This is the same treatment join keys already get.
- Routing costs one read, one cache and two narrow filters, with no shuffle and
  no dependence on a non-null key.
- **Ingestion gains row filtering it did not have.** A single-source pipeline
  previously had no way to filter at all: blocks carry no predicates, and the
  self-join workaround needed a key to match on. `source -> passthrough ->
  target` is now a complete pipeline with no join anywhere in the document.
- **A passthrough discards rows silently, and that is the wrong tool for
  rejects.** Rows excluded by a predicate leave no trace — correct when they are
  *routed* somewhere else, wrong when they are bad data being dropped. Rejection
  belongs to `quality` with its dead-letter table, for exactly the reasons in
  ADR 0005: a load that discards rows without saying which turns a data problem
  into an investigation with no evidence.
- Schema goes to **1.3**; a document needs it only if it uses
  `type: "passthrough"`.
