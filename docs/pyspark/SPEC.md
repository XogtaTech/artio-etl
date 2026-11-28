# ETL Engine — Design & Development Specification

**Working name:** etl-engine (final product name TBD, branded "<Name> BY XOGTATECH")
**Author:** Raj (xogtatech) · **Spec version:** 0.1 · **Date:** 2026-07-30
**Sources:** handwritten design notes of 2026-07-29, follow-up decisions of 2026-07-30, Artio Orchestra/Palate UI conventions.

---

## 1. Overview

A visual, metadata-driven ETL platform. Users design pipelines on a block canvas in a web UI; every block is a named Spark dataframe. The design is captured as a **JSON pipeline definition** — not generated code — which is checked into **Bitbucket**. At run time, a **PySpark engine** fetches that JSON and interprets it: reading sources, applying joins and transforms, and writing to targets with append or SCD semantics. The engine is generic; the JSON is the only per-pipeline artifact.

The product follows the xogtatech house UI (as used in Palate and Artio Orchestra) and runs on Spark 4.2 with Iceberg/Delta targets, Polaris and Unity Catalog support, and Cobrix for mainframe (EBCDIC/copybook) sources. **Artio Orchestra is the orchestration engine**: it triggers engine runs and supplies run-time parameters as additional metadata on its job definitions.

### Goals

Design pipelines visually with zero hand-written Spark code; keep every pipeline versioned, diffable, and reviewable in git; keep the engine a single generic interpreter so there is no per-pipeline code to maintain; support both modern lakehouse sources/targets and mainframe file formats in one tool.

### Non-goals (v1)

Scheduling/orchestration (owned by **Artio Orchestra** — the engine is a Artio Orchestra job type, not a scheduler), arbitrary user-authored code in pipelines (transforms are limited to the registered Spark SQL function vocabulary), streaming (v1 is batch + CDC apply).

---

## 2. Architecture

Three planes, with git as the contract between design and execution:

| Plane | Component | Responsibility |
|---|---|---|
| Design | **UI** (React + Vite) | Block canvas; captures the pipeline as JSON; reads JSON back to re-render |
| Contract | **Bitbucket repo** | Versioned pipeline JSONs; source of truth; PR review workflow |
| Control | **API service** | Serves the UI: connection registry, schema-discovery requests, Bitbucket commits/fetches |
| Execution | **PySpark engine** | Fetches JSON from Bitbucket, validates, interprets, executes on Spark 4.2 |

Flow: UI → (save) → API → Bitbucket commit → **Artio Orchestra job fires** (schedule/calendar/event) → engine fetches JSON → Spark execution → target tables.

**Run trigger & parameters (decision, 2026-07-30):** run triggering aligns with Artio Orchestra. The engine is invoked as a Artio Orchestra job (Spark runtime type); Artio Orchestra owns schedules, calendars, and events. Run-time parameters — watermarks, run dates, environment values — come from the orchestration engine, carried as **Artio Orchestra additional metadata** on the job and passed to the engine at launch. Pipeline JSONs reference parameters as `${name}`; the engine substitutes the Artio Orchestra-supplied values before execution.

Schema discovery flows the other way: UI (expand block) → API → **on-demand Spark driver** → Cobrix (copybook/EBCDIC) or JDBC/ODBC (database metadata) → column list back to the UI. Decision: an on-demand driver is good enough — no long-running metadata service. Schema lookups are design-time operations; a few seconds of driver spin-up is acceptable.

### UI / engine split

The UI never executes anything and the engine never designs anything. Their only shared artifact is the pipeline JSON, validated against a JSON Schema on both sides (UI save time, engine fetch time). This means a hand-edited JSON committed directly to Bitbucket is legal as long as it validates — the UI will re-render it faithfully.

---

## 3. UI design

### 3.1 Conventions

The UI reuses the xogtatech design system from Palate/Artio Orchestra (documented separately in `ui-conventions`): left sidebar shell with white active-pill nav and "BY XOGTATECH" brand block; eyebrow + bold title page headers with project/operator context inputs, dark-mode toggle and Refresh; small-caps gray labels; white rounded cards with 1px borders; blue primary / outlined secondary buttons; green/amber status colors; diamond empty states.

### 3.2 Block canvas

The core screen is a canvas of **blocks**, each representing a dataframe with a unique, enforced name.

A **source block** carries connection info plus table/SQL info (for databases) or file + layout info (for files). Its source can be a JDBC/ODBC connection, a full table, or a SQL command.

A block **expands** to show its column panel: one row per column — `col | type | keep/drop (checkbox) | transform`. Column names and types are resolved by the backend (see §5) and displayed read-only; keep/drop and transform are user-editable. The column panel uses the standard form conventions (small-caps labels, grouped selects for the transform function picker).

**Join nodes** connect blocks: the user configures join type (all SQL join types), join keys ("join using"), and filters. A join's output is itself a named dataframe block, so chains compose: `df1 + df2 → join → df3`, `df3 + df4 → join → df6`.

**Any dataframe block can become a target load** — not just the last one in a chain (the July 29 sketch's "final target" was illustrative, not a constraint). Marking a block as a target load opens the target panel, which asks for: type of load (append / SCD), keys, tracked dimensions, effective-date fields, and the destination (format/catalog/table). A pipeline can mark several blocks as targets; each becomes an entry in the JSON's `targets` array, and intermediate dataframes that feed both a target and further joins are handled by the engine's auto-caching.

Pipeline-level views reuse Artio Orchestra patterns: stat-card rows for run/job counts, the topology strip for pipeline stage summaries, diamond empty states for a blank canvas.

### 3.3 Screens (v1)

Overview (project at a glance), Pipelines (list + canvas editor), Connections (registry of named connections), Runs (execution history), Settings. Same sidebar shell throughout.

---

## 4. Pipeline metadata — the JSON definition

The design metadata **is** the JSON; the engine uses it as its feed. One JSON file per pipeline, checked into Bitbucket. Top-level shape:

```json
{
  "version": "1.0",
  "pipeline": {
    "name": "customer_dim_load",
    "description": "Customer SCD2 dimension load",
    "parameters": [
      {"name": "watermark", "type": "timestamp"}
    ],
    "blocks": [
      {
        "name": "df_customers",
        "source": {
          "kind": "jdbc",
          "connection": "oracle_crm",
          "mode": "sql",
          "sql": "SELECT * FROM crm.customers WHERE updated_dt > ${watermark}"
        },
        "columns": [
          {"name": "cust_id",  "type": "bigint", "keep": true},
          {"name": "email",    "type": "string", "keep": true,
           "transform": {"fn": "lower", "args": []}},
          {"name": "legacy_cd","type": "string", "keep": false}
        ]
      },
      {
        "name": "df_accounts",
        "source": {
          "kind": "file",
          "connection": "mainframe_landing",
          "format": "ebcdic",
          "layout": {"kind": "copybook", "ref": "layouts/accounts.cpy"},
          "path": "landing/accounts/*.dat"
        },
        "columns": []
      }
    ],
    "joins": [
      {
        "name": "df_cust_acct",
        "left": "df_customers",
        "right": "df_accounts",
        "type": "left",
        "using": ["cust_id"],
        "filters": ["acct_status = 'A'"]
      }
    ],
    "targets": [
      {
        "block": "df_cust_acct",
        "format": "iceberg",
        "catalog": "polaris_prod",
        "table": "gold.customer_dim",
        "load": {
          "mode": "scd2",
          "keys": ["cust_id"],
          "trackedColumns": ["email", "acct_type"],
          "effectiveFrom": "updated_dt"
        }
      }
    ]
  }
}
```

Rules baked into the schema:

1. `version` is mandatory — the engine dispatches on it as the schema evolves.
2. Block and join output names are unique within a pipeline. The UI and engine semantic validators enforce this cross-array rule after JSON Schema shape validation.
3. **No secrets in the JSON.** `connection` is a name; the engine resolves credentials from its own connection store/vault at run time.
4. `source.kind` ∈ {`jdbc`, `odbc`, `file`, `iceberg`, `delta`}; **ODBC is used only where JDBC isn't supported** — JDBC is the default database path. File layouts come from a copybook, a user-supplied file layout, or are extracted from self-describing formats (Avro/Parquet/ORC). Iceberg and Delta sources name a configured Spark `catalog` and logical `table`, so pipelines can move data between governed zones without rereading the original source.
5. Transforms reference **registered Spark SQL functions** by name with arguments — the engine never evals arbitrary code.
6. `targets` is an **array**, and **any named dataframe can be a target load** — a target's `block` may reference any source block or join output, not only terminal ones; selecting target load in the UI prompts for load type (append/SCD), keys, dimensions, and effective-date fields. Multi-target is no different from single-target (the engine loops the writers, and auto-caching covers dataframes feeding several targets). `load.mode` ∈ {`append`, `overwrite`, `scd2`, `cdc`}; `cdc` applies change captures to Iceberg (first-class) or Delta (append-basic).
7. Caching is not declared by the user: the engine detects any dataframe referenced more than once and caches it automatically. (An optional per-block `cache: true` override is reserved in the schema.)
8. `parameters` declares the run parameters a pipeline expects (referenced as `${name}` in SQL/paths/filters); **values are supplied at launch by Artio Orchestra** as additional metadata on the job — never stored in the pipeline JSON.

The formal JSON Schema lives in `schemas/pipeline.schema.json` and is versioned alongside both UI and engine (monorepo).

---

## 5. Schema discovery (backend-driven)

The backend resolves all column/table details the UI displays. Two paths:

**Databases (JDBC/ODBC):** the on-demand driver connects with the named connection and pulls table and column metadata (or runs the user's SQL with a `LIMIT 0`-style probe to get the projected schema for SQL-mode blocks).

**Files:** copybooks and EBCDIC layouts are parsed with **Cobrix**; user-supplied file layouts are parsed directly; Avro/Parquet/ORC schemas are extracted from the files themselves.

**Catalog tables (Iceberg/Delta):** the configured Spark catalog resolves the logical table and returns its schema. Optional time-travel reader options are audited per format (`snapshot-id`/`as-of-timestamp` for Iceberg, `versionAsOf`/`timestampAsOf` for Delta).

The API service queues a discovery request, spins up the on-demand Spark driver, and returns `[{name, type}]` to the UI, which populates the block's column panel. Discovery results may be cached per (connection, table/sql/layout) with manual Refresh in the UI.

---

## 6. Engine execution semantics

The engine is a generic PySpark application (Spark 4.2), launched as a **Artio Orchestra job**: Artio Orchestra fires it (schedule/calendar/event) with the pipeline name, git ref, and run parameters from the job's additional metadata. A run proceeds:

1. **Fetch** — pull the pipeline JSON from Bitbucket at a given ref (branch/tag/commit); record the commit SHA in the run manifest.
2. **Validate** — against `pipeline.schema.json`; hard-fail on violation. Verify every declared parameter has a value from Artio Orchestra; substitute `${name}` references.
3. **Plan** — build the dataframe DAG from blocks and joins; topologically order; detect dataframes referenced more than once and mark them for caching.
4. **Read sources** — JDBC/ODBC reads (table or SQL pushdown); file reads via Spark readers; EBCDIC via Cobrix with the referenced copybook; Iceberg/Delta tables through their configured Spark catalogs.
5. **Project & transform** — apply keep/drop, then per-column transforms as Spark SQL function calls (`F.expr` over the registered vocabulary).
6. **Join** — apply join type, keys, and filters per join node.
7. **Write targets** — loop over the `targets` array (multi-target is just more iterations; source dataframes feeding several targets are already cached): Iceberg or Delta through the configured catalog (Polaris or Unity Catalog):
   - `append` / `overwrite` — direct writes.
   - `scd2` — merge on `keys`, close out rows where any `trackedColumns` changed (effective-from/to + current flag columns), insert new versions.
   - `cdc` — apply change captures; Iceberg-first (copy-on-write merge), Delta limited to append semantics.
8. **Manifest** — emit a run record (pipeline name, JSON commit SHA, parameters used, row counts, durations, outcome) for the Runs screen and Artio Orchestra's run outcome tracking.

Transform vocabulary: **the registry is a UI wrapper over existing Spark SQL functions — nothing is reinvented.** Spark's built-in function catalog is the implementation; the registry only adds the metadata the UI needs (function name, signature/arity, argument hints, grouping for the picker). It can be generated from Spark's own catalog (`spark.catalog.listFunctions()` / `DESCRIBE FUNCTION`) with a curated overlay, and the engine applies transforms by handing the function call straight to Spark (`F.expr`). Shared via the schemas area so the picker and the executor never disagree.

**Constraints are enforced on arguments as well** (decision, 2026-07-30): each registry entry carries per-argument constraints — argument type, optionality/defaults, allowed values (enums, e.g. date-format patterns or trim modes), and numeric ranges where applicable. The UI enforces them at design time (the argument inputs simply won't accept invalid values), and the engine revalidates against the same registry before execution, since a hand-edited JSON can bypass the UI. An argument that violates its constraints is a validation failure — caught at dry-run/CI, never at run time against real data.

### Dry-run validation (decision, 2026-07-30)

The engine pass can be validated **locally on a Spark driver** — no cluster or cloud infrastructure needed. A dry-run phase executes the full fetch → validate → plan → execute path while replacing/simulating the cloud elements:

- **Locations** — target catalogs/tables swapped for a local catalog and temp paths.
- **Event/notification messages** — stubbed emitters instead of real endpoints.
- **Data** — none or minimal: schema-correct empty (or tiny sampled) dataframes stand in for sources.

This verifies the things that actually break pipelines — column references resolve, SQL parses, join keys exist, transforms are valid, target schemas line up — before any real run. Because it needs only a local driver, dry-run also slots into CI: a pipeline PR in Bitbucket can be gated on a passing dry-run.

---

## 7. Bitbucket integration

The API service owns the git interaction: saving a pipeline in the UI commits the JSON to Bitbucket (feature branch or direct, per repo policy); pipeline promotion is a normal PR review — the JSON diffs cleanly. The engine fetches read-only at run time by ref. Auth via Bitbucket HTTP access tokens held by the API service and engine config, never in pipeline JSON.

## 8. Setup & deployment

A setup component detects **where it runs** and downloads/installs all needed services for that environment — Spark 4.2 runtime and required JARs (Cobrix, Iceberg/Delta, JDBC drivers), the API service, and the UI bundle. The same installer logic adapts per target (local dev box, on-prem server, cloud VM/cluster); environment detection chooses what to provision and how services are wired together.

## 9. Repository layout (monorepo)

```
etl-engine/
├── docs/          # this spec + future design docs
├── schemas/       # pipeline.schema.json + transform function registry (shared contract)
├── examples/      # sample pipeline JSONs
├── ui/            # React + Vite app (xogtatech house style)
├── services/api/  # control-plane API: connections, discovery, Bitbucket
├── engine/        # PySpark interpreter (fetch → validate → plan → execute)
└── setup/         # environment-aware installer
```

Each area has a README explaining what it does; the monorepo keeps `schemas/` in lockstep with both UI and engine.

## 10. Development plan

**M1 — Contract first.** Finalize `pipeline.schema.json` v1; generate the transform registry from Spark's function catalog (+ curated overlay); hand-write 2–3 example pipelines; engine validates and pretty-prints a plan (no execution).

**M2 — Engine core.** Sources (JDBC + Parquet), keep/drop, transforms, joins, append target to Iceberg on a local catalog. **Dry-run mode** (local driver, simulated locations/events, empty schema-correct dataframes) lands here and becomes the CI gate for pipeline PRs. Golden-file tests: JSON in → expected dataframe out.

**M3 — UI canvas.** Shell + canvas + column panel against the API's discovery endpoint (JDBC first); save/load JSON to Bitbucket.

**M4 — Mainframe & SCD.** Cobrix/EBCDIC sources, copybook discovery; SCD2 merge writer; run manifests + Runs screen.

**M5 — CDC & catalogs.** CDC apply (Iceberg-first), Polaris + Unity Catalog wiring, Delta append targets.

**M6 — Setup.** Environment-aware installer; end-to-end install → design → commit → run on a clean machine.

## 11. Development tracking (decision, 2026-07-30)

Product development is tracked in **Jira** and versioned in **Bitbucket** (SSH remote — `git@bitbucket.org:<workspace>/etl-engine.git`). Everything stays in the Atlassian pair: the Bitbucket workspace holds both this product repo and the separate runtime repo of pipeline JSONs (§7).

Jira carries one epic per milestone (M1–M6) with stories beneath (starter set in `docs/jira-import.csv`). Branch names and commit messages carry the Jira key (`feature/ETL-123-…`, `ETL-123: …`); with Jira and Bitbucket natively linked, every branch, commit, and PR auto-links to its issue — full traceability without manual bookkeeping, and smart commits (`ETL-123 #close`) work out of the box. PRs are the only path to `main` and are gated on the dry-run CI check (Bitbucket Pipelines) once M2 lands. Full workflow in `CONTRIBUTING.md`.

## 12. Resolved questions (2026-07-30)

**ODBC scope** — ODBC is the fallback, used only where JDBC isn't supported; JDBC is the default database path.

**Parameters** — supplied by the orchestration engine: Artio Orchestra passes run parameters (watermarks, run dates, etc.) as additional metadata on the job; pipeline JSONs declare expected parameters and reference them as `${name}`; the engine validates and substitutes at launch.

**Multi-target** — supported from v1; `targets` is an array and multi-target makes no difference to the engine (loop the writers; auto-caching covers shared upstream dataframes).

**Run trigger** — aligned with Artio Orchestra: the engine runs as a Artio Orchestra job; Artio Orchestra owns schedules, calendars, events, and run outcomes.
