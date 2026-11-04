# 0003 — Cache release follows materialization, not plan position

- **Status**: Accepted
- **Date**: 2026-07-30
- **Affects**: `docs/IMPLEMENTATION_BLUEPRINT.md` §7.3 and §8,
  `engine/src/etl_engine/interpreter/execute.py`

## Context

The blueprint's cache lifetime rule reads: "After each consuming join or target
completes, decrement each input's counter. Unpersist a cached dataframe when its
counter reaches zero."

Taken literally that rule is wrong for Spark, and implementing row 19 made the
reason concrete. `left.join(right, ...)` is a transformation: it returns a new
dataframe and reads nothing. A join "completes" microseconds after it starts,
long before any data exists. If a join completing decrements its inputs, then a
source consumed by exactly one join is unpersisted during plan construction —
before the first action has populated the cache. The cache would then be
populated on the write, immediately after the only code path that could have
released it has already run, so the block stays pinned until the session ends.
The counter would be doing the opposite of its job in both directions.

The same argument applies to any lazy engine, so this is a property of the
execution model rather than of one Spark version.

## Decision

Consumption is counted at materialization. The only event that moves the ledger
is a **completed target write**, which is the only point where an action has
actually run.

When a write completes, the target's input records one consumption. A node whose
remaining count reaches zero retires: its cached frame is unpersisted, and it
passes one consumption to each of its own dependencies, so releases cascade
upstream in the order data genuinely stopped being needed. A self-join lists its
input twice in `dependencies` and therefore decrements it twice, preserving the
blueprint's requirement.

Everything else in §7.3 stands unchanged: the planner still decides *what* to
cache and why, caching is still lazy, and failure cleanup still unpersists every
held frame before the error propagates.

## Alternatives considered

- **Force an action per node** (`df.count()` or a zero-row action) so that
  "completes" becomes true. Rejected: it adds a full extra pass over every
  intermediate dataframe to satisfy a bookkeeping definition, and turns one
  Spark job into many. Dry-run may still force an action to resolve the
  analyzer; that is a different purpose and stays opt-in.
- **Unpersist everything at the end of the run.** Simple, and it is what the
  failure path already does, but it holds storage memory for the whole run and
  makes the planner's `consumer_count` decorative.
- **Reference counting inside a Spark listener.** Correct in principle and far
  more machinery than a pipeline of this size needs; it also moves the policy
  out of the executor, where the blueprint wants it visible.

## Consequences

- Cache release is observable in tests without a Spark session: a fake frame
  records `unpersist()`, and the ledger's cascade is asserted against fake ports.
- A dataframe with no target downstream is never consumed and so never retires
  through the ledger; end-of-run cleanup releases it. That case is already a
  semantic warning ("declared but never joined or written").
- The blueprint §7.3 wording is superseded by this record.
