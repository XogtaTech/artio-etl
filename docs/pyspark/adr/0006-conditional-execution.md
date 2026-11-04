# 0006 — Conditional execution is a guard, resolved as early as it can be

- **Status**: Accepted
- **Date**: 2026-07-31
- **Affects**: `schemas/pipeline.schema.json` (version 1.2),
  `engine/src/etl_engine/models.py`, `interpreter/plan.py`,
  `interpreter/execute.py`, `validation/semantic.py`, `lineage.py`

## Context

Every pipeline the engine can express today runs in full. Real loads do not:

- a full reload reads history, an incremental one reads a delta — one pipeline,
  two paths, chosen by a parameter;
- an empty extract should not overwrite a target with nothing;
- a reconciliation branch runs on the last day of the month and not otherwise.

Without conditional execution these are worked around by cloning the pipeline
per case, which duplicates the column list and the quality rules and lets the
copies drift, or by wrapping the engine in a scheduler script that decides which
of several pipelines to invoke — moving the decision out of the artifact that is
reviewed, validated, and lineage-tracked, into shell.

Two things are being conflated in the phrase "conditional execution", and they
have different costs:

1. **Conditions known before any data is read** — parameters. `${load_mode}` is
   supplied when the run starts.
2. **Conditions that are facts about data** — "does the delta have rows". These
   cannot be known until something has run.

## Decision

A `when` guard may be attached to a **block**, a **join**, or a **target**. It
holds one comparison, not an expression language:

```json
{ "kind": "parameter", "parameter": "load_mode", "operator": "equals",      "value": "full" }
{ "kind": "rowCount",  "dataframe": "df_deltas", "operator": "greaterThan", "value": 0      }
```

When the comparison is false the node is **skipped**, and skipping propagates:
anything reading a skipped dataframe is skipped, and a target whose dataframe
was skipped is skipped. Skipped is not failed — the run succeeds, and the
manifest records each skip with the guard that caused it.

**A guard resolves at the earliest point it can, and that point is part of the
contract.** A `parameter` guard resolves in the planner, before Spark starts, so
the plan already shows which branch will run and a dry run proves it. A
`rowCount` guard cannot be resolved by the planner at all, so it resolves in the
executor immediately before the guarded node, and both arms stay in the plan.
This split is why the two kinds are separate tags rather than one predicate over
a mixed namespace: an author reading a plan needs to know whether a decision has
already been made or is still open, and a single unified condition type would
make that invisible.

A comparison rather than a SQL string, for parameter guards, because the planner
must stay free of Spark (blueprint §7) and a hand-written expression evaluator
is a new injection surface and a new dialect to document. A comparison also
type-checks against the parameter's declared type at validation time:
`greaterThan` on a boolean is a semantic error with a JSON Pointer, not a
surprise at 3am.

A `rowCount` guard names a dataframe, and **that reference is a consumption**.
It participates in ordering (the counted dataframe is planned before its
guarded node) and in the cache ledger, so a dataframe counted by a guard and
then written is cached and counted once rather than computed twice.

## Alternatives considered

- **A boolean SQL expression, evaluated by Spark.** Uniform and familiar, and it
  makes the planner depend on a session — the plan stops being a pure function
  of the definition, and `plan` in CI stops being possible without a cluster.
- **`if`/`then`/`else` blocks nesting the graph.** Matches how the feature is
  usually described and fights everything else in the contract: `blocks` and
  `joins` are flat lists keyed by name, and nesting would give a dataframe two
  possible parents and the UI a tree to render on a canvas that draws a DAG.
  A guard is an attribute of a node, so the graph shape does not change.
- **Guards only on targets.** Covers "don't write nothing" and not the branch
  case, and would still read the skipped branch's sources — the expensive part.
- **A skipped run reported as failed.** Rejected: a pipeline that correctly did
  nothing is not an incident, and paging on it teaches operators to ignore
  pages.
- **Evaluating parameter guards at run time too, for uniformity.** Rejected
  because it discards the property that makes them worth having: a plan that
  already knows.

## Consequences

- The plan document gains `skipped` and `skipReason` per node and per target, so
  a reviewer sees the effect of a parameter on a pipeline's shape in CI, in a
  diff, without running anything.
- A `rowCount` guard costs one Spark action (`count()`). The counted dataframe
  is cached by the planner because the guard is a consumer, so the count is paid
  once — but it is a real materialization, and an author choosing this over a
  parameter guard should know they are asking for it.
- Skipped work releases cache correctly: a skipped node retires in the ledger,
  which passes the consumption upstream exactly as a completed write does.
  Without this a skipped branch would pin its inputs in executor memory for the
  rest of the run (ADR 0003).
- **Lineage reports what ran.** A run event omits a skipped target, because
  claiming an edge that did not happen is worse than having no edge. The static
  `JobEvent`, which describes the pipeline rather than a run, keeps both arms and
  marks the conditional ones.
- A dry run resolves parameter guards and reports `rowCount` guards as
  unresolved, validating both arms. It must not claim to know a data fact.
- **Skipping does not propagate upwards.** A source whose only consumer was
  skipped is still read, because "this dataframe now has no consumers" is
  already a legal state today — a block with no target runs — and quietly
  changing it under a different feature's name would be worse than the waste.
  The read is lazy, so the cost is schema discovery, not data movement; an
  author who wants the source untouched guards the source itself, which is the
  case the plan output makes visible.
- Schema goes to **1.2**; a document needs it only if it uses `when`.
