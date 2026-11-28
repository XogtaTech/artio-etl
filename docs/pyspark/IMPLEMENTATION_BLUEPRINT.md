# ETL Engine Implementation Blueprint

**Status:** implementation contract for v1.0  
**Audience:** contributors implementing one file at a time  
**Governing document:** `docs/SPEC.md`

This document converts the product specification into implementation-ready
contracts. It intentionally contains interfaces, invariants, algorithms, and
acceptance checks rather than production implementations.

## 1. Decisions frozen for v1

1. JSON Schema validates document shape. Engine and UI semantic validators
   validate graph references, uniqueness, registry membership, and rules that
   depend on more than one field.
2. Pipeline JSON is the durable source of truth. UI-only canvas positions are
   stored in an optional `pipeline.design` object and ignored by the engine.
3. A pipeline is immutable during a run. Fetching resolves a git ref to a commit
   SHA; all pipeline and layout reads for that run use the SHA, never the moving
   ref.
4. Parameter values remain typed until rendered into a specific context. SQL
   rendering escapes literals; path rendering rejects control characters and
   path traversal. Blind string replacement is forbidden.
5. Planning is pure and Spark-free. It accepts a validated pipeline model and
   returns an immutable execution plan.
6. A transform applies to its owning column. The owning column is the implicit
   first Spark function argument; declared `args` follow it.
7. Join `filters` are post-join predicates. Source-side filtering belongs in a
   source SQL query or a future explicit pre-join filter field.
8. SCD2 input must contain at most one row per business key. Duplicate keys fail
   before the target is mutated.
9. CDC requires operation and sequence metadata. Ambiguous or duplicate latest
   events fail before the target is mutated.
10. Dry-run uses the same validator, planner, transforms, and join executor as a
    real run. Only source acquisition, target persistence, and external event
    emission are replaced by dry-run adapters.

## 2. Contract layers

Validation is deliberately staged so errors are deterministic and useful.

| Stage | Owner | Requires Spark | Examples |
|---|---|---:|---|
| Parse | fetcher | no | invalid JSON, duplicate JSON keys |
| Structural | shared JSON Schema | no | missing field, wrong type, unknown field |
| Semantic | interpreter validation | no | duplicate names, dangling references, cycles |
| Registry | transforms validation | no | unknown function, invalid argument value |
| Resolution | dry-run/executor | yes | missing columns, ambiguous join output, SQL parse error |
| Runtime | adapters/writers | yes | unavailable connection, write conflict |

Every validation error uses this envelope:

```json
{
  "code": "JOIN_REFERENCE_NOT_FOUND",
  "path": "/pipeline/joins/0/right",
  "message": "Join 'df_cust_acct' references unknown dataframe 'df_accounts'.",
  "details": {"reference": "df_accounts"}
}
```

`code` is stable and machine-readable. `path` is an RFC 6901 JSON Pointer.
Errors are accumulated when later checks remain meaningful; Spark execution
does not begin if any validation error exists.

## 3. Pipeline schema design

The existing `schemas/pipeline.schema.json` remains the v1 contract, with these
changes made before it is frozen.

### 3.1 Root and design metadata

Keep `version: "1.0"`. Add optional design metadata under `pipeline`:

```json
{
  "design": {
    "viewport": {"x": 0, "y": 0, "zoom": 1},
    "nodes": {
      "df_customers": {"x": 120, "y": 80},
      "df_cust_acct": {"x": 620, "y": 240}
    }
  }
}
```

Rules:

- `nodes` is keyed by dataframe name and may omit nodes.
- Orphan position keys are semantic warnings, not execution failures.
- Coordinates are finite numbers; zoom is in `[0.1, 4]`.
- Engine model parsing preserves `design`, but planning ignores it.
- UI deserialization creates deterministic fallback positions for missing nodes.

### 3.2 Source discriminators

Discriminated unions are encoded with `if`/`then` on the discriminator rather
than `oneOf`, so a failure is reported against the branch the author selected.
See [ADR 0001](adr/0001-discriminated-unions-use-if-then.md).

Replace the database source's loose `mode` shape with nested alternatives:

- `mode: "table"` requires `table` and forbids `sql`.
- `mode: "sql"` requires `sql` and forbids `table`.
- SQL must contain exactly one read-only statement after parsing.
- `connection` is a registry identifier, not a URL.

File layout rules:

| Format | Layout rule |
|---|---|
| `ebcdic` | `copybook` required with `ref` |
| `fixed` | `file-layout` required with `ref` |
| `avro`, `parquet`, `orc` | layout omitted or `extracted` without `ref` |
| `csv` | explicit columns required in the block for deterministic runs |

Add optional format-specific `options` as an object whose values are scalar
strings, numbers, or booleans. Semantic validators allow only an audited option
set per format. Secret-like keys (`password`, `token`, `secret`, `credential`,
`privateKey`) are rejected recursively and case-insensitively.

### 3.3 Columns and transforms

Add optional `alias` to a column. The output name is `alias ?? name`. Output
names within a block must be unique after keep/drop.

Transform arguments use an explicit tagged representation:

```json
{
  "name": "event_ts",
  "type": "string",
  "keep": true,
  "alias": "event_date",
  "transform": {
    "fn": "to_date",
    "args": [
      {"kind": "literal", "value": "yyyy-MM-dd'T'HH:mm:ss"}
    ]
  }
}
```

Supported argument kinds:

```json
{"kind": "literal", "value": "yyyy-MM-dd"}
{"kind": "column", "value": "timezone_name"}
```

Literal values may be string, number, boolean, or null. Column values must be
column names present after projection. Raw SQL expressions are not accepted.

### 3.4 Joins

For `inner`, `left`, `right`, `full`, `semi`, and `anti`, `using` must contain at
least one unique key. For `cross`, `using` must be absent or empty. A key must
exist on both inputs.

Because Spark can retain duplicate non-key names and make later references
ambiguous, resolution rejects a join whose two inputs share non-key output
names. Contributors must alias those columns in their source blocks before the
join. This is intentionally stricter than Spark.

Join references may point to source blocks or earlier/later-declared join
outputs. Array order is presentation order, not execution order.

### 3.4a Passthrough nodes

`joins` holds every dataframe derived from another dataframe, so `type:
"passthrough"` lives there: one input, no `right`, no `using`, and at least one
predicate. The schema forbids the join fields on it rather than ignoring them.
It is named for its shape — rows pass through, minus the ones the predicates
exclude — rather than `filter`, which would read as a kind of join.

This exists because the alternative was a self `semi` join carrying the
predicate, which drops every row whose join key is null and reports success
(ADR 0007). Two passthroughs over one source is the routing case: one read, one
cache, two narrow filters.

`JoinSpec.inputs` answers arity — one name or two — and planning, cycle
detection, column resolution and lineage all use it rather than reading `right`.

`source -> passthrough -> target` is a complete pipeline, which is how a
single-source ingestion filters rows; before this there was no way to, since
blocks carry no predicates. Predicates run after projection and transforms, so
they name output names (`alias ?? name`).

Filtering is not rejection. A predicate drops rows silently, which is right when
they are routed elsewhere and wrong when they are bad data — that case belongs
to `quality` and its dead-letter table (ADR 0005).

### 3.5 Target load variants

Represent `load` as a discriminated union instead of one permissive object,
encoded per [ADR 0001](adr/0001-discriminated-unions-use-if-then.md). Each
variant is a named `$def`: `loadAppend`, `loadOverwrite`, `loadScd2`, `loadCdc`.

Append:

```json
{"mode": "append"}
```

Overwrite:

```json
{"mode": "overwrite", "strategy": "table"}
```

Only table overwrite is supported in v1. Dynamic partition overwrite is a
future schema addition.

SCD2:

```json
{
  "mode": "scd2",
  "keys": ["cust_id"],
  "trackedColumns": ["email", "acct_type"],
  "effectiveFrom": "updated_dt",
  "effectiveTo": "effective_to",
  "currentFlag": "is_current"
}
```

`keys`, `trackedColumns`, and `effectiveFrom` refer to input columns.
`effectiveTo` and `currentFlag` name target metadata columns. Keys and tracked
columns are non-empty and disjoint. The effective-from value is non-null.

CDC:

```json
{
  "mode": "cdc",
  "keys": ["cust_id"],
  "operationColumn": "_op",
  "sequenceColumn": "_sequence",
  "operations": {
    "insert": ["I"],
    "update": ["U"],
    "delete": ["D"]
  },
  "deleteMode": "hard"
}
```

The operation groups must be non-empty and pairwise disjoint. `sequenceColumn`
must be orderable and non-null. Iceberg supports insert/update/delete. Delta v1
accepts inserts only and rejects update/delete events during validation.

### 3.6 Rules JSON Schema cannot enforce

The semantic validator owns these invariants:

- parameter names are unique;
- source block names and join output names are globally unique;
- join and target references resolve;
- the dataframe graph is acyclic;
- transform functions exist in the selected registry version;
- placeholders reference declared parameters;
- required runtime parameters are present and no undeclared values are used;
- target keys and tracked columns are valid against the resolved dataframe;
- a `when` guard names a declared parameter or an existing dataframe, compares
  against a literal that parameter's declared type could hold, and — on a block
  or join — does not count its own rows;
- source mode, file layout, target mode, and target format combinations are
  supported;
- no field contains inline credentials.

## 4. Transform registry schema

Create both `schemas/transform-registry.schema.json` and
`schemas/transform-registry.json`. The registry is generated, then overlaid with
curated UI and safety metadata.

```json
{
  "version": "1.0",
  "sparkVersion": "4.2",
  "functions": [
    {
      "name": "substring",
      "group": "string",
      "description": "Returns a substring of the input column.",
      "returnType": "string",
      "arguments": [
        {
          "name": "position",
          "kind": "literal",
          "types": ["integer"],
          "required": true,
          "minimum": 1
        },
        {
          "name": "length",
          "kind": "literal",
          "types": ["integer"],
          "required": true,
          "minimum": 0
        }
      ],
      "inputTypes": ["string"],
      "enabled": true
    }
  ]
}
```

Registry rules:

- `name` values are unique and match Spark's canonical SQL names.
- The owning column is implicit and is not repeated in `arguments`.
- `kind` may be `literal`, `column`, or `literal-or-column`.
- `types` uses JSON-facing types: `string`, `integer`, `number`, `boolean`,
  `null`.
- Optional constraints are `enum`, `minimum`, `maximum`, `pattern`, and
  `default`.
- Variadic functions use `variadic` on the final argument definition.
- Nondeterministic, aggregate, generator, window, session-dependent, file,
  network, and internal functions default to `enabled: false`.
- Generation is reproducible: sort groups and functions, normalize whitespace,
  and fail when an enabled function lacks a curated signature.

Do not expose the whole Spark catalog automatically. The catalog discovers
candidates; the overlay is the allowlist.

Transforms are exposed in two tiers — curated overlay signatures, and safe
catalog functions offered through the editor's custom option with autocomplete
and hover. Unsafe classes reach neither tier. See
[ADR 0002](adr/0002-curated-and-custom-transform-tiers.md).

## 5. Python domain model

Use frozen dataclasses and enums in `engine/src/etl_engine/models.py`. Parsing
from untrusted dictionaries occurs once, after structural validation.

```python
from dataclasses import dataclass
from enum import StrEnum
from typing import Mapping, TypeAlias


JsonValue: TypeAlias = (
  bool | int | float | str | list["JsonValue"] | dict[str, "JsonValue"] | None
)


class SourceKind(StrEnum):
    JDBC = "jdbc"
    ODBC = "odbc"
    FILE = "file"


@dataclass(frozen=True, slots=True)
class ParameterSpec:
    name: str
    type: str
    description: str | None = None


@dataclass(frozen=True, slots=True)
class TransformArgument:
    kind: str
    value: JsonValue


@dataclass(frozen=True, slots=True)
class TransformSpec:
    function: str
    arguments: tuple[TransformArgument, ...]


@dataclass(frozen=True, slots=True)
class ColumnSpec:
    name: str
    data_type: str
    keep: bool
    alias: str | None
    transform: TransformSpec | None


@dataclass(frozen=True, slots=True)
class PipelineDefinition:
    version: str
    name: str
    description: str | None
    parameters: tuple[ParameterSpec, ...]
    blocks: tuple["BlockSpec", ...]
    joins: tuple["JoinSpec", ...]
    targets: tuple["TargetSpec", ...]
    design: Mapping[str, JsonValue] | None
```

Source and load variants are separate dataclasses; do not create a single class
full of optional fields.

## 6. Fetch and parameter algorithm

### 6.1 Immutable fetch

1. Resolve `{repository, requested_ref}` to `commit_sha`.
2. Fetch the pipeline path at `commit_sha`.
3. Parse JSON with duplicate-key detection.
4. Validate structure and semantics without substitution.
5. Collect layout refs and fetch each at the same `commit_sha`.
6. Return `FetchedPipeline(definition, commit_sha, artifacts)`.

Retry only idempotent GET requests, at most three attempts with bounded
exponential backoff and jitter. Do not retry 4xx responses except 429.

### 6.2 Typed parameters

Runtime input is a JSON object supplied through one CLI file argument or stdin,
not a shell-expanded JSON string:

```sh
etl-engine run --pipeline pipelines/customer.json --ref main \
  --parameters-file /run/artio-orchestra/parameters.json
```

For each declared parameter:

1. Require a supplied value.
2. Reject booleans where integer is expected.
3. Parse dates as ISO 8601 calendar dates.
4. Parse timestamps as ISO 8601 with an explicit offset; normalize to UTC.
5. Parse decimals from strings to avoid binary floating-point loss.
6. Reject undeclared supplied parameters by default.

Render placeholders by context:

- SQL and join filters: canonical escaped SQL literals, including `DATE`,
  `TIMESTAMP`, and quoted strings with doubled single quotes.
- Paths: plain text after rejecting NUL/control characters, absolute-path
  injection, and `..` traversal segments.
- Non-template fields: substitution is forbidden.

Every `${name}` must occupy one complete lexical value. Placeholders inside SQL
quoted strings are invalid because the renderer adds the required quoting.

## 7. Planning algorithm

The planner has no Spark imports.

### 7.1 Node and plan types

```python
@dataclass(frozen=True, slots=True)
class PlanNode:
    name: str
    kind: str
    dependencies: tuple[str, ...]
    consumer_count: int
    cache: bool


@dataclass(frozen=True, slots=True)
class ExecutionPlan:
    pipeline_name: str
    nodes: tuple[PlanNode, ...]
    targets: tuple["PlannedTarget", ...]
```

### 7.2 Build and sort

1. Add one zero-dependency node for each source block.
2. Add one node for each join with dependencies `(left, right)`; for a self-join,
   retain both dependency edges for consumer counting.
3. Resolve all references against the global node map.
4. Run Kahn's topological sort using declaration index as the stable tie-breaker.
5. If sorted count differs from node count, run DFS on the unresolved subgraph
   to report one concrete cycle path.
6. Count every dependency edge and every target reference as a consumption.
7. Set `cache = explicit_cache is True or consumer_count > 1`.

Complexity is $O(V + E)$ in time and space.

Example cycle error:

```text
PIPELINE_CYCLE: df_a -> df_b -> df_c -> df_a
```

### 7.3 Cache lifetime

Execution maintains a remaining-consumer counter. Cache a node immediately
after materialization if its plan says `cache`. Decrement each input's counter
when a consumption completes, and unpersist a cached dataframe when its counter
reaches zero, including on failure cleanup. A self-join decrements twice.

Because Spark is lazy, a join "completing" is not a consumption: the only event
that moves the counter is a completed target write, from which releases cascade
upstream. See [ADR 0003](adr/0003-cache-release-follows-materialization.md).

Caching is lazy by default. Writers and downstream actions materialize it. Dry
run may call a zero-row action to force analyzer resolution.

### 7.3a Guards

A `when` guard is resolved at the earliest point that can answer it, and where
it resolved is recorded in the plan (ADR 0006):

- a `parameter` guard is answered by the planner when values are supplied; the
  node is marked `skipped` with its reason and left out of every consumer count;
- a `rowCount` guard is answered by the executor; the node is marked
  `conditional` and its counted dataframe is an ordinary dependency edge, so it
  participates in ordering, cycle detection and consumer counting;
- skipping propagates to every consumer and to targets, and a skipped run
  succeeds.

Two ledger rules follow from §7.3 and are easy to get wrong in opposite
directions. A node skipped at **run** time must be retired, so it passes one
consumption to each input exactly as a completed write does; a node the
**planner** skipped must not be, because it contributed no edges to the counts.

### 7.4 Stable plan output

Plan JSON is a public debugging and golden-test artifact. Emit sorted object
keys, declaration-stable arrays, no timestamps, and no credentials. Include:

- pipeline and schema versions;
- commit SHA;
- ordered nodes with dependencies and cache reason;
- targets in declaration order;
- for guarded entries only, the guard, whether it is skipped, why, and whether
  it is still conditional — absent keys keep an unguarded plan byte-identical;
- warnings.

Guard literals come from the document and may be printed; a supplied parameter
value may not.

## 8. Execution algorithm

Execution uses ports so production and dry-run share orchestration:

```python
class SourceReader(Protocol):
    def read(self, block: BlockSpec, artifacts: ArtifactMap) -> DataFrame: ...


class TargetWriter(Protocol):
    def write(self, dataframe: DataFrame, target: TargetSpec) -> WriteResult: ...


class ManifestSink(Protocol):
    def emit(self, manifest: RunManifest) -> None: ...
```

For each plan node:

1. Source: adapter read, verify discovered schema, project kept columns, apply
   transforms, alias outputs, optionally cache.
2. Join: obtain dependencies, verify keys and ambiguity, execute join, apply
   post-join filters, optionally cache, release consumed dependencies.
3. Targets: process in declaration order; write and record metrics; release the
   target's input after each completed write.
4. On any failure: mark the current stage failed, unpersist all cached frames,
   emit a failed manifest, and re-raise the typed engine error.

Transform expressions must be built with PySpark `Column` APIs and allowlisted
function dispatch. Do not concatenate an executable expression string from
pipeline values. `F.expr` may be used only after a registry-owned renderer has
escaped every identifier and literal.

## 9. SCD2 algorithm

Target metadata columns are `effectiveFrom`, `effectiveTo`, and `currentFlag`.
The open-ended `effectiveTo` value is null. Equality for tracked values is
null-safe.

Preconditions, checked before mutation:

- input keys are non-null and unique;
- effective-from is non-null;
- current target rows are unique by key;
- target has the required metadata columns;
- source effective-from is later than the matched current row's effective-from;
- schema evolution is disabled in v1.

For each incoming row:

1. No current target match: insert a row with `effectiveTo = null` and
   `currentFlag = true`.
2. Current match and every tracked column is null-safe equal: do nothing.
3. Current match and any tracked column differs:
   - update the current target row to `effectiveTo = incoming.effectiveFrom`
     and `currentFlag = false`;
   - insert the incoming row with `effectiveTo = null` and
     `currentFlag = true`.

The close and insert must commit atomically through the table format. Compute a
change hash over canonical tracked-column values to simplify comparison, but
retain direct null-safe comparison tests as the correctness oracle. Hash
collision must not be able to produce a false unchanged result; compare columns
when hashes match if a non-cryptographic hash is used.

Concurrent writers rely on Iceberg optimistic concurrency. Retry the complete
merge at most twice only for a recognized commit conflict, rebuilding against a
fresh snapshot each time. Never retry an unknown write failure.

## 10. CDC algorithm

Preconditions:

- keys, operation, and sequence are non-null;
- operation maps to exactly one configured category;
- within each batch, retain the greatest sequence per key;
- equal greatest sequences for one key are invalid unless rows are identical;
- Delta v1 contains insert events only.

Iceberg merge behavior:

| Event | Existing key | Result |
|---|---:|---|
| insert | no | insert |
| insert | yes | fail duplicate insert |
| update | yes | update non-metadata columns |
| update | no | fail missing update |
| delete | yes | hard delete |
| delete | no | no-op, counted in metrics |

Persist the greatest applied sequence per pipeline target in the run-state
store. A replay with sequence less than or equal to the saved watermark is
ignored and counted. The target table commit and external watermark update are
not assumed atomic; after a crash, idempotent replay against the target snapshot
must produce the same result.

## 11. Dry-run architecture

Dry-run accepts a fixture bundle keyed by source block name:

```text
fixtures/
  df_customers.schema.json
  df_customers.rows.json
  df_accounts.schema.json
```

Rows are optional; absent rows produce an empty dataframe from the declared
schema. Tiny rows are preferred when validating join behavior.

Dry-run adapters:

- `FixtureSourceReader`: builds dataframes from fixture schemas/rows.
- `AnalysisTargetWriter`: validates target compatibility and writes only to a
  run-scoped temporary local catalog when writer SQL itself must be analyzed.
- `MemoryManifestSink`: captures output for tests.
- `LocalArtifactProvider`: reads only from an explicit fixture root.

Dry-run must prove:

- all names and references resolve;
- source schemas match declared columns;
- transforms analyze and return compatible output types;
- join keys and filters analyze;
- target keys/metadata columns exist;
- writer statements parse against temporary tables.

An empty dataframe cannot prove value-dependent behavior, so golden tests with
tiny rows remain mandatory for joins, SCD2, and CDC.

## 12. Run manifest schema

Add `schemas/run-manifest.schema.json`:

```json
{
  "manifestVersion": "1.0",
  "runId": "01J...",
  "pipeline": {"name": "customer_dim_load", "commitSha": "abc123..."},
  "mode": "run",
  "status": "succeeded",
  "startedAt": "2026-07-30T10:00:00Z",
  "finishedAt": "2026-07-30T10:01:02Z",
  "parameters": {"watermark": "2026-07-29T00:00:00Z"},
  "stages": [],
  "targets": [],
  "error": null
}
```

Requirements:

- IDs are sortable UUIDv7 or ULID values.
- Status is `running`, `succeeded`, `failed`, or `cancelled`.
- Parameter values may be recorded only when their parameter definition is not
  sensitive; v1 pipeline parameters are non-secret by policy.
- Stage metrics include name, kind, duration, and optional row count.
- Counting rows is disabled by default because it can trigger an extra Spark
  action. Writers report affected counts when available.
- Errors include stable code, sanitized message, stage, and retryability. Stack
  traces remain in engine logs, not the manifest API.

## 13. Control-plane API

Implement FastAPI under `services/api/`. Publish OpenAPI and generate the UI
client types from it.

| Method | Path | Purpose |
|---|---|---|
| `GET` | `/v1/connections` | list redacted connection metadata |
| `POST` | `/v1/connections` | create named connection and vault secret |
| `PUT` | `/v1/connections/{name}` | update metadata or rotate secret |
| `DELETE` | `/v1/connections/{name}` | delete if no protected references |
| `POST` | `/v1/discoveries` | enqueue schema discovery |
| `GET` | `/v1/discoveries/{id}` | read queued/running/result/error state |
| `GET` | `/v1/pipelines` | list pipeline paths at a ref |
| `GET` | `/v1/pipelines/{path}` | fetch document and commit SHA |
| `PUT` | `/v1/pipelines/{path}` | validate and commit with optimistic SHA |
| `GET` | `/v1/runs` | filter and paginate manifests |
| `GET` | `/v1/runs/{runId}` | fetch one manifest |
| `POST` | `/v1/runs` | engine-authenticated manifest ingestion |

Pipeline saves require `expectedCommitSha`. A stale value returns `409` with
the current SHA; the API never silently overwrites concurrent edits. Discovery
is asynchronous because driver startup exceeds a normal request budget.

Connection responses never contain secrets or resolvable secret identifiers.
The API and engine share a `ConnectionResolver` interface but use independently
scoped identities.

## 14. UI state contract

Use a normalized TypeScript model:

```typescript
type PipelineEditorState = {
  document: PipelineDefinition;
  nodesByName: Record<string, CanvasNode>;
  selectedNodeName: string | null;
  dirty: boolean;
  baseCommitSha: string;
};
```

Rules:

- Semantic state lives in `document`; components do not own duplicate copies.
- Canvas position changes update `document.pipeline.design`.
- Selection, open panels, hover, and pending requests are ephemeral and are not
  serialized.
- Unknown JSON fields are rejected by v1 schema, not discarded.
- Saving validates locally, sends `baseCommitSha`, and updates it from the API
  response.
- Multiple targets are supported, and any named dataframe may be targeted.

Use React Flow for the established graph interaction engine and Ajv 2020 for
client-side schema validation. Do not implement graph dragging, zooming, or JSON
Schema validation from scratch.

## 15. File-by-file implementation order

Each row is a mergeable increment. Do not start the next row until its check
passes.

| # | File(s) | Deliverable | Focused check |
|---:|---|---|---|
| 1 | `schemas/pipeline.schema.json` | close structural gaps and add design metadata | all examples validate; negative fixtures fail |
| 2 | `schemas/transform-registry.schema.json` | registry meta-schema | valid/invalid registry fixtures |
| 3 | `schemas/transform-registry.overlay.json` | curated Spark allowlist metadata | overlay schema validation |
| 4 | `engine/src/etl_engine/registry/generate.py` | deterministic Spark catalog generator | golden registry diff is empty |
| 5 | `schemas/transform-registry.json` | generated runtime registry | validates and names are unique |
| 6 | `engine/src/etl_engine/errors.py` | stable typed error hierarchy | serialization unit tests |
| 7 | `engine/src/etl_engine/models.py` | immutable domain model | parse/round-trip unit tests |
| 8 | `engine/src/etl_engine/validation/schema.py` | draft 2020-12 validation | structural negative tests |
| 9 | `engine/src/etl_engine/validation/semantic.py` | cross-field invariants | table-driven semantic tests |
| 10 | `engine/src/etl_engine/fetcher/bitbucket.py` | immutable ref/SHA fetch | mocked HTTP tests |
| 11 | `engine/src/etl_engine/parameters.py` | typed parsing and contextual rendering | injection and type boundary tests |
| 12 | `engine/src/etl_engine/interpreter/plan.py` | DAG, sort, cycle, cache plan | golden plan tests |
| 13 | `engine/src/etl_engine/interpreter/render.py` | stable text/JSON plan output | snapshot test |
| 14 | `engine/src/etl_engine/cli.py` | `validate` and `plan` commands | CLI exit-code tests |
| 15 | `engine/src/etl_engine/sources/base.py` | source reader protocol and dispatch | fake adapter tests |
| 16 | `engine/src/etl_engine/sources/jdbc.py` | JDBC table/query reads | local JDBC integration test |
| 17 | `engine/src/etl_engine/sources/files.py` | Parquet first, then native formats | local Spark fixture tests |
| 18 | `engine/src/etl_engine/transforms/apply.py` | projection and registered transforms | dataframe golden tests |
| 19 | `engine/src/etl_engine/interpreter/execute.py` | node execution and cache release | fake-port orchestration tests |
| 20 | `engine/src/etl_engine/targets/append.py` | Iceberg append/overwrite | local catalog test |
| 21 | `engine/src/etl_engine/dry_run.py` | fixture adapters and analysis | full example dry-run |
| 22 | `schemas/run-manifest.schema.json` | run record contract | manifest fixture validation |
| 23 | `engine/src/etl_engine/manifest.py` | lifecycle metrics and sink port | success/failure tests |
| 24 | `engine/src/etl_engine/main.py` | compose CLI application | subprocess smoke test |
| 25 | `services/api/pyproject.toml` and app skeleton | FastAPI/OpenAPI base | API health test |
| 26 | API connections, discovery, pipelines, runs modules | control-plane endpoints | contract tests per router |
| 27 | UI Vite/React/TypeScript skeleton | buildable shell and generated API client | typecheck and build |
| 28 | `ui/src/state/` | normalized state and round-trip | JSON round-trip tests |
| 29 | `ui/src/canvas/` and `ui/src/panels/` | editor workflow | component and Playwright tests |
| 30 | `engine/src/etl_engine/targets/scd2.py` | atomic SCD2 behavior | scenario matrix |
| 31 | `engine/src/etl_engine/targets/cdc.py` | idempotent Iceberg CDC | replay scenario matrix |
| 32 | Cobrix, catalogs, installer | environment integrations | containerized end-to-end test |

## 16. Required test matrices

### Semantic planner

- empty/duplicate parameter names;
- block-block, block-join, and join-join name collisions;
- forward join references;
- missing references and self/multi-node cycles;
- cross joins with keys and keyed joins without keys;
- source consumed by one join and one target is cached;
- self-join counts two consumers;
- isolated source not targeted is a warning;
- duplicate non-key join columns fail resolution.

### Parameters

- missing and extra values;
- boolean rejected as integer;
- decimal precision retained;
- timestamp without offset rejected;
- SQL quotes escaped;
- placeholder inside quoted SQL rejected;
- path traversal and control characters rejected;
- undeclared placeholder rejected.

### SCD2

- new key insert;
- unchanged tracked values, including nulls;
- one and multiple tracked values changed;
- duplicate input key;
- duplicate current target key;
- null key or effective-from;
- late effective-from;
- commit conflict retry and retry exhaustion;
- failure before mutation leaves target unchanged.

### CDC

- each operation with existing and absent keys;
- multiple ordered events for one key;
- duplicate greatest sequence identical/conflicting;
- replay below watermark;
- unknown operation;
- Delta update/delete rejection;
- crash and replay idempotence.

## 17. Definition of done

A file increment is done only when:

1. Its public types and errors match this blueprint.
2. Focused unit or contract tests cover happy path and boundary failures.
3. No secret or credential value appears in logs, plans, API responses, or
   manifests.
4. Examples and schemas validate together.
5. Documentation changes accompany contract changes.
6. The narrow check passes locally before broader tests run.

When implementation reveals a missing decision, add an ADR under `docs/adr/`
and update this blueprint in the same change. Do not hide new policy inside an
adapter or UI component.
