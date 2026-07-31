# 0005 — Quality rules require a dead-letter destination

- **Status**: Accepted
- **Date**: 2026-07-31
- **Affects**: `schemas/pipeline.schema.json` (version 1.1),
  `engine/src/etl_engine/quality/`, `engine/src/etl_engine/models.py`

## Context

A pipeline can now declare data quality rules: column rules constraining one
column's values, and row rules as predicates over the whole row. Any such rule
divides the input into rows that satisfy it and rows that do not.

The rows that do not are the entire point. A quality gate that reports
"3,412 rows failed `email_notNull`" and discards them has converted a data
problem into an investigation with no evidence: the operator knows a load broke
but cannot see a single row that broke it, and the upstream team cannot be shown
what arrived. In practice that gap is filled by someone re-running the pipeline
with logging bolted on, against data that has since moved.

Making the destination optional does not solve this. Optional configuration is
provided when a pipeline is written carefully and omitted when it is written in
a hurry — which is the same pipeline that will fail at 3am.

## Decision

`quality` requires `deadLetter`. The JSON Schema enforces it, so a pipeline
carrying rules without a destination cannot validate, cannot be committed
through the API, and cannot be saved from the editor.

Rejected rows are written **under every failure action**, including `fail`:

| `onFailure` | Rejected rows | The run |
|---|---|---|
| `fail` (default) | written | stops before the target write |
| `warn` | written | continues, everything written |
| `quarantine` | written | continues, only passing rows written |

Writing the rejects before deciding the run's fate is the part that matters:
a stopped run is precisely the one whose rejected rows someone needs.

The dead-letter table is an ordinary `TargetSpec` with `append`, so it goes
through the same writer, identifier validation and failure handling as any other
target — not a second write path with its own defects. Append because it is a
log: overwriting would erase the previous failure while investigating this one.
Each rejected row carries the rules it broke, the dataframe, the run ID and a
timestamp, because a dead-letter table nobody can interpret is a landfill.

This is a schema change, so per `schemas/README.md` the contract goes to **1.1**
and the engine reads both. A document only needs 1.1 when it uses `quality`.

## Alternatives considered

- **Optional destination.** Rejected when the point is that it will be omitted
  exactly where it is needed.
- **A conventional side table** (`<target>_rejected`). No configuration to
  forget, but it invents a table in a governed catalog where DDL is managed
  externally, and silently picks a namespace nobody chose.
- **Rejects only under `quarantine`.** Reads naturally and is wrong: `fail`
  produces the failure most worth investigating, and would be the one action
  that keeps no evidence.
- **Failing rows in the manifest.** Manifests are operational records served by
  an API; putting data in them leaks whatever the failing rows contain into a
  system with different access control.

## Consequences

- A pipeline with rules always has somewhere for bad rows to go, checked at
  design time by the same schema the editor validates against.
- Two evaluators implement one rule vocabulary: `deequ`
  (`com.amazon.deequ:deequ:2.0.18-spark-4.1`, which does run on Spark 4.2) and
  `native`, built on Spark aggregations for deployments that cannot take the
  dependency. The choice is explicit; a silent substitution would hide which
  engine produced a verdict.
- Deequ needs **one Check per rule**. It collapses every constraint within a
  Check into a single row-level column named after the check, so a Check holding
  several rules can say that a row failed but not which rule it broke.
- Tolerance defaults to zero on every rule: one bad row fails it unless somebody
  deliberately allowed for more.
