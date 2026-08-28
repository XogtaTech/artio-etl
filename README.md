# etl-engine (working name) — BY XOGTATECH

A visual, metadata-driven ETL platform. Pipelines are designed on a block canvas in a web UI, captured as **JSON pipeline definitions**, versioned in **Bitbucket**, and executed by a generic **PySpark engine** (Spark 4.2) that interprets the JSON — no per-pipeline code, ever.

```
 UI (design)  ──save──▶  Bitbucket (JSON, source of truth)  ──fetch──▶  Engine (execute)
     ▲                                                                      │
     └────────────── schema discovery via on-demand Spark driver ◀──────────┘
```

## Repository map

| Area | What it is |
|---|---|
| [`docs/`](docs/) | Design & development spec, future design docs |
| [`schemas/`](schemas/) | The pipeline JSON Schema + transform registry — the shared contract between UI and engine |
| [`examples/`](examples/) | Sample pipeline JSONs that validate against the schema |
| [`ui/`](ui/) | React + Vite web app — block canvas, xogtatech house style |
| [`services/api/`](services/api/) | Control-plane API — connections, schema discovery, Bitbucket commits |
| [`engine/`](engine/) | PySpark interpreter — fetch → validate → plan → execute |
| [`setup/`](setup/) | Environment-aware installer — provisions everything based on where it runs |

## Key decisions (July 2026)

- UI follows the Palate/Raaga design system; every canvas block is a named dataframe.
- Design metadata is JSON; the engine uses it as its feed. Validated on both sides against `schemas/pipeline.schema.json`.
- Schema discovery is backend-driven: Cobrix for copybooks/EBCDIC, JDBC/ODBC for databases, via an **on-demand** Spark driver (no long-running metadata service).
- Any dataframe used more than once is cached automatically by the engine.
- Targets: Iceberg/Delta; CDC Iceberg-first; Polaris & Unity Catalog supported; SCD2 merge built in.
- No secrets in pipeline JSON — connections are named references resolved by the engine.
- **Raaga is the orchestrator**: the engine runs as a Raaga job; run parameters arrive as Raaga additional metadata (`${name}` substitution). ODBC only where JDBC isn't supported. Multi-target supported from v1 (`targets` is an array).

Start with [`docs/SPEC.md`](docs/SPEC.md).
Implement from [`docs/IMPLEMENTATION_BLUEPRINT.md`](docs/IMPLEMENTATION_BLUEPRINT.md), which freezes the v1 contracts, algorithms, and file-by-file order.

## Local development

The governance binding is bundled with the source-only delivery and is not
fetched from PyPI. From the delivery root, install it and the engine in order:

```bash
./bootstrap-python.sh etl-engine
etl-engine/engine/.venv/bin/python -m pytest etl-engine/engine/tests
```

For a manual install from `etl-engine/engine`, install
`../../xogtatech-platform-shared/governance-contract/generated/python` before
running `python -m pip install -e '.[dev]'`.
