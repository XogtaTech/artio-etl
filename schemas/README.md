# schemas/

**The shared contract between the UI and the engine.** This folder is why the project is a monorepo: both sides validate against the same files, so they can never drift apart silently.

- **pipeline.schema.json** — JSON Schema (draft 2020-12) for pipeline definitions. The UI validates on save; the engine validates on fetch. A pipeline JSON that fails validation is rejected on both sides — including hand-edited JSONs committed straight to Bitbucket.
- **transform-registry.json** (planned) — a **UI wrapper over Spark's built-in SQL functions** (nothing reinvented): per function, the metadata the picker needs — name, signature/arity, argument hints, grouping — plus **per-argument constraints** (type, optionality/defaults, allowed values, ranges), enforced by the UI at design time and revalidated by the engine before execution. Generated from Spark's own function catalog with a curated overlay; the engine executes by handing the call straight to Spark. Drives the UI's transform picker AND the engine's validation, so the picker and the runtime never disagree.

- **run-manifest.schema.json** — the record of one run: which commit it read, what each stage did, what was written, and — when it failed — a stable code, the stage it failed in, and whether a retry is worth attempting. Both engines emit it and the control-plane API serves it, so all three validate against this file. Two rules the schema itself enforces: a finished run has an end time, and a failed run carries an error (and nothing else does). Run IDs are UUIDv7 or ULID so runs page in creation order; `commitSha` accepts the literal `local`, which marks a run against a working copy and must not be mistaken for a reproducible one.

  Two notes on what the Go engine does with it. It emits no `stages`: it does not time individual blocks, joins and targets, and an array of fabricated durations would be worse than an absent optional field — the PySpark engine, which does time them, fills it. And because `additionalProperties` is false, what that engine reports and this schema has no room for — quality violations, SCD2 merge accounting, rows read, joins that spilled — is written beside the manifest as `<runId>.detail.json` rather than dropped.

  `target.block` matched `^df_[a-z0-9_]*$` until 2026-09-08. The `df_` prefix is a convention in some documents, not a rule: pipeline.schema.json spells a dataframe name `^[a-z][a-z0-9_]*$`, and this repository's own `window_dedup` pipeline writes from a block called `latest_only`. The pattern now matches the grammar it describes runs of.

- **openlineage/** — the vendored OpenLineage spec (`2-0-2`) and the facet schemas the engine emits. Vendored rather than fetched so the contract can be validated offline: a test suite that reached the network to check a contract would fail for reasons unrelated to the code. Upgrading the spec is a deliberate act, visible in a diff.

Structural rules enforced here include the mandatory `version` field, named connection references, transform argument shapes, and load-mode shapes. Cross-document and graph rules — unique dataframe names, resolved references, registry membership, cycle detection, and credential-pattern rejection — are enforced by the shared semantic validators described in `docs/IMPLEMENTATION_BLUEPRINT.md`.

Schema changes require a version bump and must keep the engine able to read older versions.

A document claims the lowest version its contents need, so adding a feature to
the contract does not invalidate every pipeline that ignores it:

| version | needed by |
|---|---|
| `1.0` | everything else |
| `1.1` | `quality` — data quality rules and their dead-letter table (ADR 0005) |
| `1.2` | `when` — conditional execution guards (ADR 0006) |
| `1.3` | a `passthrough` join — a dataframe derived from one input (ADR 0007) |
| `1.4` | `groupBy` / `aggregates` / `having` on a derived dataframe (ADR 0008) |
| `1.5` | an Iceberg or Delta catalog table as a block source |
| `1.6` | an `scd2` load declaring `deletedFlag` and how deletes arrive (ADR 0003) |
| `1.10` | a target's `maintenance` block (compaction and snapshot expiry between cdc batches); versions compare as numbers, so 1.10 is newer than 1.9 |
| `1.11` | a block's `preserveOrder`: a block with window columns hands its rows on in the order they were read; without it the rows may leave grouped by window partition |

`1.4` and `1.5` were built in parallel and both originally claimed `1.4`. They
are numbered separately because the claim is what a reader uses to decide
whether an engine can run a document: one number covering two unrelated
features would have told an engine that supports grouping that it also speaks
to a catalog, which is a promise neither feature made.

The editor computes this from the document rather than pinning a constant, so
removing the last guard takes a document back to 1.1 or 1.0.

The registry carries **two** vocabularies. `functions` are per-column
transforms, reachable only from a block's `columns[].transform`. `aggregates`
are reductions over a group, reachable only from a join's `aggregates`. They are
separate lists rather than one list with a flag, because the two positions in a
document are structurally different: an aggregate in a column transform has no
group to reduce, and a transform in an aggregate position has nothing to do.
Both are generated from `transform-registry.overlay.json`, which stays the
allowlist (ADR 0002, ADR 0008).
