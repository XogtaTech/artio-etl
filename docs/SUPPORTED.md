# The supported execution contract

What this engine supports, and what happens outside it.

This file is generated from internal/envelope. Do not edit it by hand — edit
the package and run `go run ./cmd/supported`. The release gate fails if
the two disagree, which is the point: the statement and the behaviour are the
same object.

## How to read the "held by" column

- **refused** — a pipeline outside this boundary is rejected before any data is
  read. The boundary is a bound.
- **detected** — a pipeline outside this boundary runs, and the run reports
  afterwards that it was outside. This is a measurement, not a bound. Every
  such row names what is missing to make it one.

The distinction is deliberate and is not a formality. An engine that reports
excessive memory after the fact has told you something true about a run that
already happened; it has not kept a promise about the next one.

## Operations

### scalar functions

- **Supported:** 254 functions, resolved through the same registry the planner uses
- **Outside:** a function this engine does not implement is refused at plan time, naming what was available instead
- **Held by:** refused

### window functions

- **Supported:** 11: the ranking family, the navigational three, and ntile
- **Outside:** a window function outside that set is refused at plan time
- **Held by:** refused

### aggregates

- **Supported:** 28 aggregates, the scalar-compatible slice of Spark's list plus the two collectors
- **Outside:** the regression, covariance and histogram families are refused rather than approximated: they read two columns where a Spec names one
- **Held by:** refused

## Numeric precision

### exact decimals

- **Supported:** decimal(p,s) to 18 significant digits, held as an unscaled int64 and a scale
- **Outside:** a wider decimal is refused rather than rounded, at the point the type is resolved
- **Held by:** refused

### approximate numbers

- **Supported:** float32 and float64 execute, and are never used to carry an exact decimal
- **Outside:** a target declaring the exact-numbers guarantee refuses an approximate column before a row is read
- **Held by:** refused

## Providers

### multiple-snapshots-per-commit

- **Supported:** the providers whose capability table entry says this is available
- **Outside:** refused for [unity], which cannot hold such a table; the refusal names the provider and why
- **Held by:** refused

### accepts-name-mapping

- **Supported:** the providers whose capability table entry says this is available
- **Outside:** refused for [unity], which cannot hold such a table; the refusal names the provider and why
- **Held by:** refused

## Workload shapes

### skew (a hot key)

- **Supported:** a build side whose largest partition and its hash table fit the memory budget
- **Outside:** the join runs and reports that it held more than the budget: rows that are genuinely equal hash to one partition, and re-partitioning cannot separate them
- **Held by:** detected
- **To make it a bound:** a block-nested-loop pass over an oversized partition, which would keep the budget at the cost of a scan per block

### fan-out (an exploding output)

- **Supported:** a result that fits the memory budget
- **Outside:** the join runs and reports that it held more than the budget: partitioning divides the hash table and not the result, so spilling would be slower for nothing
- **Held by:** detected
- **To make it a bound:** a streaming result the caller consumes as it is produced, rather than a frame

### an oversized row

- **Supported:** a row whose cells each fit the memory budget
- **Outside:** the join runs and reports that one cell alone exceeded the budget
- **Held by:** detected
- **To make it a bound:** a declared maximum cell size, refused at read time rather than at join time

### a slow consumer

- **Supported:** not characterised
- **Outside:** not characterised: nothing today bounds what accumulates when a destination accepts rows more slowly than the source produces them
- **Held by:** detected
- **To make it a bound:** a bounded queue between producer and consumer, and a declared behaviour when it fills — block the producer, or refuse the run

## What is not yet bounded

4 of 11 boundaries are measured rather than enforced. They are listed here together so the shortfall is one paragraph rather than something a reader has to assemble from the tables above.

- **skew (a hot key)** (workload shapes) — a block-nested-loop pass over an oversized partition, which would keep the budget at the cost of a scan per block
- **fan-out (an exploding output)** (workload shapes) — a streaming result the caller consumes as it is produced, rather than a frame
- **an oversized row** (workload shapes) — a declared maximum cell size, refused at read time rather than at join time
- **a slow consumer** (workload shapes) — a bounded queue between producer and consumer, and a declared behaviour when it fills — block the producer, or refuse the run
