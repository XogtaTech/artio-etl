# 0008 — Grouping is a field on a derived dataframe, not a node kind

- **Status**: Accepted
- **Date**: 2026-08-10
- **Affects**: `schemas/pipeline.schema.json` (version 1.4),
  `schemas/transform-registry.overlay.json`,
  `schemas/transform-registry.schema.json`,
  `engine/src/etl_engine/models.py`,
  `engine/src/etl_engine/transforms/aggregate.py`,
  `engine/src/etl_engine/interpreter/execute.py`,
  `engine/src/etl_engine/validation/semantic.py`,
  `engine/src/etl_engine/registry/generate.py`, `lineage.py`, `ui/`

## Context

The contract could filter, project, transform and join, but it could not
*reduce*. A pipeline that needed a total per region had to land the ungrouped
rows and let something downstream aggregate them, which is the same "express it
somewhere else" gap that ADR 0007 closed for row routing.

Aggregation was left out deliberately, not forgotten. ADR 0002 excluded every
aggregate function from the transform registry, and gave the reason: "an
aggregate needs grouping the model has no concept of." The blocker was that
there was nowhere to say *what to group by*, so an aggregate in a block's column
transform would have had no reduction to perform. That reason expires the moment
grouping exists; the exclusion from the **transform** path does not.

## Decision

`joins` gains `groupBy`, `aggregates` and `having`.

```json
{
  "name": "df_by_region", "left": "df_orders", "right": "df_regions",
  "type": "inner", "using": ["region_id"],
  "filters": ["status = 'settled'"],
  "groupBy": ["region"],
  "aggregates": [
    {"column": "amount", "fn": "sum"},
    {"column": "order_id", "fn": "count", "alias": "orders"}
  ],
  "having": ["sum_amount > 1000"]
}
```

**In `joins` rather than a new top-level array**, for exactly ADR 0007's reason:
`joins` is not a list of joins, it is the list of dataframes derived from other
dataframes, and targets, guards, quality rules and lineage already treat every
entry in it the same way. A grouping is one more derivation. A second array
would add a plan node kind, a canvas node type, a reducer branch, and a second
place to look when answering "where does `df_by_region` come from".

This also makes grouping available on a `passthrough`, which is how a single
source is grouped without manufacturing a join to hang it on — the same trap
ADR 0007 removed.

**`groupBy` and `aggregates` are required together.** Grouping with nothing to
aggregate is a distinct wearing the wrong name; aggregating with no keys
collapses the frame to one row. Both may earn their own contract later. Neither
should be reachable by leaving a field out.

**`having` is a separate field, not a mode of `filters`.** `filters` keeps its
existing meaning — predicates over the ungrouped rows, SQL's `WHERE` — and
`having` is the post-aggregation half. The alternative, letting `filters` mean
whichever the node's shape implies, would mean that adding `groupBy` to a
working node silently moves when its existing predicates run. That changes
results without changing the predicate, and it changes them quietly.

**The output narrows to the keys plus the aggregates.** Grouping is the only
derivation in the contract that removes columns. `_resolve_columns` returns the
reduced list, so a target, quality rule or later join that names a column
grouping dropped fails in validation with the column named, rather than as a
Spark analysis error at write time.

**Aggregates are a second vocabulary, in the registry's `aggregates` array.**
They are not merged into `functions`, so ADR 0002's invariant survives intact: a
transform is unreachable from a join's `aggregates`, and an aggregate is
unreachable from a block's column transform. Naming a transform where an
aggregate belongs is a common enough mistake that the validator says so — `lower`
is a real function, just not one that reduces a group.

The overlay remains the allowlist. `build_registry` carries `aggregates`
through, and checks two things: the name exists in the Spark catalog, as for
functions, and Spark actually classifies it as an aggregate. Without the second
check a transform smuggled into the aggregate list would be dispatched over a
grouped frame, where Spark's error names the column rather than the mistake.

**The output name is `alias ?? fn_column`.** Spark's own default is `sum(amount)`,
which is a legal column name and an awkward one everywhere downstream — a
quality rule, a `having` predicate, a target's schema. `sum_amount` is an
identifier.

### The vocabulary

Seven, in `schemas/transform-registry.overlay.json`: `count`, `sum`, `avg`,
`min`, `max`, `stddev`, `variance`. Adding one is an overlay entry and a
regeneration, not a code change.

Excluded, with reasons that are the same ones ADR 0002 used:

- `first`, `last`, `any_value` — nondeterministic without an ordering the model
  has no way to express. A rerun that produces different values makes SCD2
  close-out and idempotent CDC replay wrong rather than merely surprising.
- `collect_list`, `collect_set` — unbounded memory per group, and an order that
  is not defined.
- `approx_count_distinct`, `percentile_approx` — approximate results in a
  contract whose other numbers are exact.
- `corr`, `covar_pop`, `covar_samp`, `percentile` — more than one argument. The
  owning-column model takes exactly one, and half-expressing them here would be
  worse than leaving them out.
- Distinct aggregation — `count_distinct` and `sum_distinct` are PySpark helpers
  with no name in Spark's SQL function registry, so `F.call_function` cannot
  dispatch them. Supporting it means a `distinct` flag on the aggregate, which
  is its own contract change and its own decision.

## Alternatives considered

- **A new `aggregations` top-level array.** Rejected on ADR 0007's reasoning:
  it splits the derivation graph across two arrays, and every consumer that
  asks "what produces this dataframe" would have to look in both.
- **Grouping on a block.** A block reads one source and projects it; grouping
  there would mean the source is read, projected and reduced in one node, and
  two different groupings of one source would need two blocks reading the same
  path — the same objection that kept `filters` off blocks in ADR 0007.
- **Aggregates merged into the transform registry, distinguished by a flag.**
  Rejected because the transform picker would then offer `sum` for a block
  column, where it cannot work. Two lists make the two positions in the document
  structurally different, which is what keeps the UI and the validator honest.
- **`filters` applied after grouping when the node groups.** Rejected above: it
  changes existing documents' behaviour silently.
- **Spark's default aggregate output names.** `sum(amount)` forces quoting in
  every downstream reference and reads badly in a target schema.

## Consequences

- Schema goes to **1.4**; a document needs it only if it groups.
- `JoinSpec.is_aggregating` and `JoinSpec.grouped_output()` are the two questions
  the rest of the engine asks, so no consumer has to decide whether to trust
  `groupBy` or `aggregates`.
- Execution order inside a derived node is now: join or passthrough, `filters`,
  grouping, `having`.
- Column lineage re-keys onto the output names: a group key keeps its origins, an
  aggregate output carries the origins of the column it reduced, and the key
  itself becomes an INDIRECT influence — the same relationship a join key has,
  because it shaped every aggregate in the row without contributing a value.
- Two new error codes, `UNKNOWN_AGGREGATE` and `AGGREGATE_DISABLED`.
- **Grouping has no spill story of its own.** It inherits Spark's, which is the
  right answer here and an open question for any engine that replaces it.
