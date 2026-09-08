# 0001 — A catalog declares whether it may be written, and the engine believes it

- **Status**: Accepted
- **Date**: 2026-08-28
- **Depends on**: upstream `etl-engine` ADR 0004 (SCD2 and CDC support two
  merge strategies), which this record does not modify
- **Affects**: `internal/sources/iceberg.go`, `internal/runner/capability.go`,
  `schemas/` (catalogs file), `docs/FEASIBILITY.md`, `docs/ROADMAP.md`,
  `README.md`

> ADRs in this repository are numbered independently of the PySpark engine's.
> This is 0001 here; it depends on, and does not renumber, upstream ADR 0004.

## Context

`docs/FEASIBILITY.md`, `docs/ROADMAP.md` and the README all say SCD2 and CDC are
absent because they need MERGE semantics and a watermark. At the library level
that is no longer true. `iceberg-go v0.6.0` is already a **direct** dependency
of this module and ships every primitive the merge needs:

```
Transaction.WriteEqualityDeletes   merge-on-read upsert primitive
Transaction.NewRowDelta            merge-on-read commits
Transaction.ReplaceDataFiles       copy-on-write rewrite
Transaction.RewriteDataFiles       compaction
Transaction.Delete(filter)         row-level delete by predicate
Transaction.Overwrite(filter)      predicate overwrite
Table.SnapshotAsOf                 consistent prior-state read
```

The contract has specified SCD2 for some time and this engine simply does not
implement it. `loadScd2` requires `keys`, `trackedColumns` and `effectiveFrom`,
and optionally names `effectiveTo` and `currentFlag` (defaulting to
`effective_to` and `is_current`, with an open row's end held as NULL). So the
semantics are **already decided upstream** and are not this record's to choose:

- `effectiveFrom` is an **input column**, not the run timestamp. Processing time
  is not the business truth, and a document must be reprocessable without
  history changing underneath it.
- Intervals are **stored and closed**, not derived. Upstream's writer performs
  close-and-insert. Deriving `effective_to` at read time with
  `lead(effective_from) over (partition by key order by effective_from)` is
  cheaper to write and needs no read of prior state — this engine already has
  `lead` — but it would fork the table layout from the engine that owns the
  contract, and every plain-SQL consumer of these dimensions would see raw
  versions instead of intervals. Portability is the point of this project; that
  trade is not available.

What *is* ours to decide is everything the PySpark engine never had to face,
because Spark handled it. Spark resolves catalogs, brokers cloud credentials and
enforces which tables may be written. This engine talks to catalogs directly, so
it inherits those responsibilities.

Two facts make that urgent rather than theoretical:

1. **We support exactly one catalog.** `iceberg.go` refuses anything but a
   hadoop catalog with `UNSUPPORTED_CATALOG`, and constructs it as
   `NewCatalog(name, warehouse, nil)`. That trailing `nil` is the properties map
   — the sole channel for FileIO configuration. So there is no cloud object
   store today, despite `iceberg-go` supporting `s3`, `s3a`, `gs`, `abfs`,
   `abfss`, `wasb` and `wasbs` through gocloud, and despite the AWS and Azure
   SDKs already sitting in `go.sum`. `CatalogDef` has nowhere to put a
   credential.
2. **A writable catalog and a readable one are not distinguishable by
   protocol.** Every platform below speaks a catalog protocol we can implement.
   They differ on whether an outside engine may *commit*:

   | platform | read | write |
   |---|---|---|
   | Glue | yes | yes — a metadata store with no opinion on who commits |
   | Polaris / any spec REST catalog | yes | yes |
   | BigLake (BigQuery) | yes | only where we own the catalog and BigQuery reads |
   | Snowflake, external tables | yes | yes — we own the catalog |
   | Snowflake, managed tables | yes | **no** — Snowflake owns the metadata |
   | Databricks UniForm | yes | **no** — the Delta log is the truth |
   | Databricks UC managed Iceberg | yes | gated, deployment-dependent |

   A UniForm or Snowflake-managed table will accept data files at the object
   store while the authoritative metadata ignores them. The result is a table
   that looks committed and is not: the right row count, the wrong contents.
   That is precisely the failure `internal/runner/capability.go` exists to
   prevent, moved from the load-mode layer to the catalog layer.

## Decision

**A catalog entry declares its access, and the engine never infers it.**

The catalogs file gains two fields per entry:

```json
{
  "lake": {
    "kind": "rest",
    "warehouse": "s3://lake/warehouse",
    "access": "readwrite",
    "properties": {
      "uri": "https://polaris.internal/api/catalog",
      "credential": "client:secret",
      "s3.region": "eu-west-1"
    }
  }
}
```

- **`properties`** is passed through to the catalog constructor untouched. It is
  the same shape `contract.Connection` already uses for the JDBC dialects, so
  this is an existing pattern rather than a new concept, and it carries both
  catalog auth (`credential`, `token`, `scope`) and FileIO configuration
  (`s3.*`, `gcs.*`, `adls.*`) because `iceberg-go` reads both from one map.
- **`access`** is `read` or `readwrite`, and **defaults to `read`**. A target
  committing to a catalog not declared `readwrite` is refused before a row is
  read, naming the catalog.

**The refusal is enforced by the Iceberg target writer, and lands with it.** It
is deliberately *not* in `Check` today. Every one of the 28 targets across the
25 e2e documents declares `format: "iceberg"` with a catalog, and 23 of those
pipelines run — because `run` accepts only `csv`, `jsonl` or `parquet` for
`--format` and always lands files instead of committing. A catalog-access
refusal in `Check` would therefore reject 23 working pipelines over a commit the
engine never performs. `CatalogDef.CanWrite` exists and is tested; the check
becomes reachable at the moment there is a write to check.

Declared, never detected — the reasoning is upstream ADR 0004's, applied one
layer down. That record refused to detect a target's merge capability and fall
back, because doing so "would turn an atomic write into a non-atomic one without
anyone deciding to". Probing a catalog for writability is the same move with a
worse failure: UniForm accepts the write and reports success. There is no
reliable negative signal to detect, so the only honest source of truth is a
person declaring it.

Defaulting to `read` costs nothing today. No Iceberg target writer exists —
`internal/targets` writes csv, jsonl and parquet — so no existing catalogs file
can regress. It also means the safe direction is the lazy one.

**Catalog kinds supported: `hadoop`, `rest`, `glue`.** REST alone covers Polaris,
BigLake, Unity Catalog reads, Nessie, Lakekeeper and Gravitino; Glue covers the
AWS-native case. Two kinds retire the platform matrix as a code problem and
leave it a per-deployment policy question. `hive` and `sql` exist in the
dependency and are refused until something asks for them.

*Amended:* `hive` was added once a metastore could be tested against — see
`deploy/hive-test`. The bar in this record is not "the dependency has it" but
"something asks for it and it can be proven", and a metastore is what an
existing on-premises estate has. `sql` still has neither.

## Alternatives considered

- **Infer writability by probing the catalog.** Reports success on exactly the
  tables where it must not — UniForm's Delta log silently outranks whatever we
  commit.

  *Qualified later:* a spec REST catalog does advertise its capabilities. The
  `/v1/config` response carries an `endpoints` list, and Microsoft Fabric's
  contains only `GET` and `HEAD` — a machine-readable "no writes here", which
  this record said did not exist. It does, for that class of catalog. The
  conclusion is unchanged, because the signal is present exactly where it is
  least needed: a catalog honest enough to publish it also refuses the write.
  The dangerous case is the one that accepts a commit and lets a Delta log
  outrank it, and no `endpoints` list describes that. What the list is good
  for is failing early — refusing a declared `readwrite` against a catalog
  that publishes no write endpoint, before a run gets half way — not
  replacing the declaration.
- **Allow writes by default, refuse on failure.** Inverts the safe default, and
  the failure it relies on does not always arrive.
- **A per-target `readOnly` flag instead of a per-catalog one.** Writability is
  a property of the deployment, not of one document. Per-target would restate
  the same fact once per document and let two documents disagree.
- **Implement every catalog kind in the dependency.** `sql` adds surface with
  no current deployment behind it. (`hive` had the same status until a
  metastore was stood up to test it; the rule held, the answer changed.)
- **Keep committing as `pushparq`'s job** (the position README states today).
  Still viable for plain landed output, and this record does not retire it. But
  a committer that only sees landed files cannot prune the target read by the
  incoming merge keys, and that pruning is what makes SCD2 affordable — see
  Consequences.

## Consequences

- Cloud object stores become reachable: `s3://`, `gs://`, `abfss://` and their
  kin, through configuration rather than code.
- When the writer lands, `Check` needs the catalogs file to decide a target, so
  its signature grows a `sources.Catalogs`. `validate` may pass nil — a
  document-only check, which is what `validate` already is for connections.
- The hadoop catalog is local-filesystem only by construction: `iceberg-go`
  refuses a warehouse whose scheme is anything but `file`. So cloud storage is
  not an enhancement of the existing catalog kind, it is the reason `rest` and
  `glue` had to be added at all.
- **Read-only platforms fail honestly.** Databricks and Snowflake-managed tables
  are refused as *targets* with the reason named, while remaining readable.
  Databricks also stays reachable over the existing `databricks://` JDBC source,
  which involves no catalog at all.
- **SCD2's target read is bounded, and by machinery that exists.** Close-and-
  insert must read the rows it closes, so previous state does come back to the
  engine — merge-on-read does not avoid this, because closing a row requires its
  existing column values and its `effective_from` in order to write it back with
  an end date. But the read is `currentFlag = true` restricted to the incoming
  keys, and pushing exactly that kind of predicate into an Iceberg scan is what
  commits `e14dbff` and `d739770` built. The merge keys become a pushed
  predicate; manifest, partition and file pruning bound the read.
- **Copy-on-write and merge-on-read remain undecided**, deliberately. This
  record enables both and picks neither. CoW is universally readable and
  obliges no compaction; MOR is cheaper per commit but equality deletes are the
  least uniformly supported Iceberg feature across engines, which matters more
  here than performance does. That choice needs a workload behind it and gets
  its own record.
- **Late-arriving data is not yet answered.** A row whose `effectiveFrom`
  precedes the current open interval must split history rather than close it,
  which is a merge against arbitrary versions and not against current rows.
  Until that is designed, it must be **refused, not approximated** — the same
  rule that governs everything else here.
- Three documents state a blocker that has moved. `docs/FEASIBILITY.md`,
  `docs/ROADMAP.md` and `README.md` should say the obstacle is catalog access
  and merge strategy, not the absence of MERGE.
