# engine · interpreter/

Turns a validated pipeline JSON into an **execution plan**:

- Builds the dataframe DAG from `blocks` and `joins`; resolves name references; topologically orders execution.
- **Auto-cache detection**: any dataframe referenced more than once is marked for `.cache()` (per the design decision — users don't declare caching; an optional per-block override exists in the schema).
- Produces a plan object the executor walks; the plan can also be pretty-printed without execution (milestone M1 deliverable, and useful for CI checks on pipeline PRs).

This is deliberately separate from execution so plans are testable without a Spark session.

## Conditional execution (`when`)

A guard resolves at the earliest point it can, and where it resolves is part of
the contract (ADR 0006):

- **`parameter` guards resolve in the planner.** Given values, `build_plan`
  marks the node `skipped` with the reason, propagates that to everything
  reading it, and leaves it out of the consumer counts. `plan --parameters-file`
  therefore shows the branch a run will actually take — in CI, without a
  cluster.
- **`rowCount` guards cannot be.** The node stays in the plan marked
  `conditional`, and the executor counts and decides. The counted dataframe is
  an ordinary dependency edge, so it is ordered first, cached if the count and a
  later read are two consumptions, and cycle-checked.

Skipping is not failing: the run succeeds, and each skipped stage carries the
guard that skipped it into the manifest. Two ledger rules keep cache correct —
a node skipped at **run** time is retired so it passes one consumption to each
input (as a completed write does), while a node the planner already ruled out
must *not* be, because it contributed no edges to the counts in the first
place.

## Execution (`execute.py`)

The executor walks the plan against two ports — a source reader and a target
writer — so a real run and a dry run are the same code with different adapters.
Per node: read, verify the discovered schema, project and transform, cache when
the plan says so; per join: verify keys, refuse duplicate non-key names, join,
apply post-join filters with parameters rendered as escaped SQL literals; per
target: write in declaration order and record what the writer reports.

Cache release is driven by completed writes, not by plan position, because
Spark's transformations are lazy — see
[ADR 0003](../../../../docs/adr/0003-cache-release-follows-materialization.md).
A node whose consumers are all finished is unpersisted and passes one
consumption upstream, so releases cascade. Any failure releases every held frame
before the typed error propagates.
