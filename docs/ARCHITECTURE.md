# Architecture

The Go engine is one module. `cmd/artio-etl` is the CLI; everything it runs
lives under `internal/`. This page is the package map and the one rule that
keeps it a map: dependencies point down.

## The engine stack

Four packages drive a pipeline document. Each imports only the ones below it.

| package | what it holds |
|---|---|
| `internal/cdcserve` | the resident mode behind `serve`, `replay` and `cdc status`: per block, connector -> collapse, project and merge -> commit -> ack; its metrics, HTTP routes and scheduled maintenance; the live suites per database |
| `internal/runner` | a batch run (`run`): reads the sources, wires nodes, joins, aggregates and targets in the planned order, applies quality gates and writes dead letters, and reports the `Result` |
| `internal/plan` | what is decided before a row is read: which nodes materialise or stream, every node's schema, filters pushed into each source and the rules that bound them, window and two-pass eligibility, workers per join, target guarantees, and the capability check `validate` runs |
| `internal/execute` | what runs a node: the node itself (a frame or a one-shot stream), block projection and filtering, the parallel map pools, generators, the streamed aggregate and the window execution paths |

```
cmd/artio-etl
   |
cdcserve --> runner --> plan --> execute
   \___________\__________\_________\____> operator libraries and I/O
```

`internal/manifest` and `internal/observe` report on a finished run, so they
import `runner` and nothing imports them but the CLI.

## Operator libraries and I/O

These do not import the engine stack. Each is usable, and tested, on its own.

| package | what it holds |
|---|---|
| `internal/transforms` | the scalar function registry and its column kernels, and the catalogue of window function names |
| `internal/window` | window function evaluation: partitioning, ordering, ranking, navigation and framed aggregates, chunked, ordered and top-N |
| `internal/predicate` | the filter grammar: compile, three-valued evaluation, column-wise selection, and the tree source pushdown translates |
| `internal/aggregate` | grouping and the registered aggregates, vectorised and streaming |
| `internal/joins` | the join types as hash joins, streamed and spilled |
| `internal/quality` | rules, tolerance and the dead letter's evidence columns |
| `internal/sources` | JDBC, ODBC, Iceberg and EBCDIC file reads with projection and filters pushed down |
| `internal/targets` | landed files and the Iceberg writer: append, overwrite, history and CDC merges |
| `internal/cdc`, `internal/cdc/*` | the change-capture contract and one connector per database |
| `internal/maintain` | table maintenance: compaction and snapshot expiry |
| `internal/frame`, `internal/decimal` | the columnar frame, its null rules, and exact decimals |
| `internal/contract`, `internal/guards` | the pipeline document, its validation, and `when` conditions |
| `internal/memory`, `internal/spill`, `internal/progress` | the memory budget, spill files and progress reporting |

## The rule

- An engine layer imports only the layers below it: `cdcserve` -> `runner` ->
  `plan` -> `execute`. Never the other way.
- No operator library imports any engine layer. Only `manifest` and `observe`
  may import `runner`, for its `Result`.
- `transforms` does not import `window`. The function library knows the window
  functions' names and result kinds (so `Known` and the predicate compiler can
  answer for them); their evaluation sits above it.

`internal/archcheck` enforces all three: `go test ./internal/archcheck` reads
every package's imports from source and fails on an edge that points up. When a
package is added to the stack, add it to the list in that test and here.

## Frame ownership

A frame is built by one owner and then handed on, and once handed on it is
frozen: nobody, neither the stage that built it nor a stage that received it,
changes its rows, its columns or its schema, and no buffer it refers to is ever
recycled. A stage that wants something different builds a new frame; views make
that cheap.

"Handed on" is yielded from a stream, sent on a channel, returned from a node,
kept by a stage that retains rows (a join's build side, the aggregate recorder,
a window buffer, a dead letter, a target's open row group), or wrapped by
another frame (`View`, `Slice`, `Clone`, `NewFromColumns`, the text cells of a
`Gather`). Before that the builder may append; after it, the frame is read-only
for everyone. The garbage collector, not a stage, decides when a batch's
storage is dead.

That is the only rule that is safe, because storage is shared on purpose:
projections and slices alias columns, a string cell points into its reader's
batch buffer, a nested `Value` is a view of its column, the Iceberg writer hands
a batch's storage to Arrow without a copy, and the window plan cache is keyed by
frame identity.

What may be pooled is scratch that never becomes part of a frame: a decoder's
level and value buffers, a selection's masks, an aggregate morsel's hashes and
permutation. Each pool takes a buffer back only from its last reader.

The full statement, with the reasons, is at the top of
`internal/frame/ownership.go`. A build with `-tags artio_ownercheck` enforces
it: a frame handed on is fingerprinted and its columns marked frozen, an append
to it panics, `runner.Run` and each CDC apply re-check every frozen frame still
alive and panic on a change, and the scratch pools poison what they are given
back instead of reusing it. Without the tag the checks compile away.

```
go test -tags artio_ownercheck ./...
```

## Where a change goes

- A new scalar function: `transforms`. A new window function: its name and
  result kind in `transforms/window_names.go`, its evaluation in `window`.
- A new pushdown or streaming decision: `plan`. How the decided thing runs:
  `execute`.
- A new source or target format: `sources` or `targets`; the planner learns of
  it through `plan.Check`.
- Anything specific to a resident CDC run: `cdcserve`.
