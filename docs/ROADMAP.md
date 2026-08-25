# Roadmap

## v1.0 — current

The engine computes real pipelines end to end: eight join types, ~250 scalar
functions plus window functions verified against Spark 4.2, nested types
(list/struct/map) through storage, reads, writes and declarations, container-
capable filters via GoSQLX-parsed expressions, block-level quality gates,
guards, memory budgets with honest spilling, staged overwrites, native
connections to seven database dialects, a generated-catalog designer UI, and
a differential conformance harness against real Spark.

## v1.1 — extensibility: generic UDF support instead of lambda syntax

**Decision:** no lambda syntax in the contract. Higher-order functions in
Spark SQL (`transform`, `filter`, `exists`) are answered by a generic UDF
mechanism that any third-party logic can plug into, in three phases:

- **A. Expression UDFs.** Named scalar functions declared as expressions over
  parameters, in a registry file alongside connections:

      { "udfs": [{
          "name": "categorize_amount",
          "params": ["amount_cents"],
          "expression": "amount_cents >= 500 ? 'high' : 'low'"
      }]}

  Parsed by GoSQLX, evaluated by composing the existing function registry per
  row. Sandboxed by construction (closed grammar, no I/O), deterministic, and
  callable everywhere a registered function is — transforms, filters, nested
  inside other expressions. Reuses everything: the parser already parses
  arbitrary expressions; the registry already evaluates them.

- **B. Named-function array HOFs.** The container family grows forms that
  take a *function name* rather than lambda syntax:

      array_transform(items, 'upper')
      array_filter(entries, 'udf_is_recent', 30)

  No new contract grammar; works with all built-ins plus every phase-A UDF;
  covers most of what Spark lambdas are used for.

- **C. External code (WASM or subprocess).** Genuinely custom third-party
  logic in other languages. Deferred until a concrete customer requirement
  exists — the isolation and marshalling engineering is real, and nothing in
  the current workload shape demands it.

**Why not lambda syntax:** it would fork the document contract from the
PySpark engine, which cannot honour it — breaking cross-engine portability,
the project's core promise, for expressiveness the UDF path delivers anyway.
Spark-routed documents using real lambdas remain a typed refusal naming the
feature.

## Final-phase items (scheduled, not started)

- Live verification of the five non-Postgres connection dialects against real
  endpoints (env-var-gated integration tests).
- A Spark INT column hashes as 4 bytes where this engine's integers are
  always 64-bit; documents written against INT keys must be read as BIGINT.
  Documented divergence, revisited only if INT-key hashing becomes a real
  compatibility complaint.
