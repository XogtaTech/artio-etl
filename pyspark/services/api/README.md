# services/api/

**Control-plane API** — the backend the UI talks to. It never runs pipelines; it mediates everything around them:

- **Connections registry** — named connections (JDBC/ODBC/file landing zones). Credentials live here (vault-backed), never in pipeline JSON. Pipeline definitions reference connections by name only.
- **Schema discovery** — receives "resolve columns for this block" requests from the UI, spins up an **on-demand Spark driver** (decision: no long-running metadata service), which uses JDBC/ODBC metadata for databases or Cobrix for copybook/EBCDIC layouts, and returns `[{name, type}]` for the block's column panel.
- **Bitbucket integration** — commits pipeline JSONs on save (branch/PR per repo policy), lists and fetches pipelines for the UI, holds the Bitbucket access token.
- **Runs** — records run manifests emitted by the engine (pipeline, JSON commit SHA, parameters used, counts, durations, outcome) and serves them to the Runs screen. Triggering itself is owned by **Raaga** — the engine is a Raaga job; this API does not schedule anything.

## Layout

- `src/control_plane/app.py` — the application factory. Settings are passed in
  rather than read at import, so a test builds an app with fixtures wired in and
  a deployment builds one from the environment.
- `src/control_plane/routers/` — one module per resource, mounted under `/v1`
  (connections, discovery, pipelines, runs — row 26).
- `src/control_plane/main.py` — the `etl-control-plane` command.

## Endpoints

| Method | Path | Notes |
|---|---|---|
| `GET` | `/v1/connections` | redacted metadata; never a secret |
| `POST` | `/v1/connections` | create and store the credential |
| `PUT` | `/v1/connections/{name}` | update metadata, rotate the secret, or both |
| `DELETE` | `/v1/connections/{name}` | refused while a pipeline references it |
| `POST` | `/v1/discoveries` | enqueue; `202` with a `Location` to poll |
| `GET` | `/v1/discoveries/{id}` | queued / running / succeeded / failed |
| `GET` | `/v1/pipelines` | metadata at a ref |
| `GET` | `/v1/pipelines/{path}` | document and commit SHA |
| `PUT` | `/v1/pipelines/{path}` | validate, then commit against `expectedCommitSha` |
| `GET` | `/v1/runs` | filter by pipeline/status, cursor-paged newest first |
| `GET` | `/v1/runs/{runId}` | one manifest |
| `POST` | `/v1/runs` | engine-authenticated ingestion |

Four rules are worth knowing before reading the code:

- **The credential path is one-way.** Properties go in on create and rotation
  and are handed to the secret store; responses carry property *names* and a
  URL with userinfo and query stripped. Rotation replaces the whole property
  set — merging would leave a retired credential in place.
- **A save is validated, then checked for staleness.** Structural and semantic
  validation run first (an invalid document is invalid regardless of who wrote
  last), then `expectedCommitSha`; a mismatch returns `409` with the current
  SHA so the editor can re-read and merge.
- **Discovery is asynchronous and honest.** With no runner configured, a job
  fails immediately saying so. Returning invented columns would be worse: they
  would be committed into a pipeline as if they were real.
- **Run ingestion is closed by default.** Run history records what touched
  production, so `POST /v1/runs` requires the engine's bearer token and returns
  `503` until one is configured. Manifests are validated against
  `schemas/run-manifest.schema.json` and are idempotent on run ID, because the
  engine emits a `running` manifest and then a final one for the same run.

## Running it

```sh
PYTHONPATH=services/api/src:engine/src \
CONTROL_PLANE_ENGINE_TOKEN=dev-engine-token \
  .venv/bin/python -m control_plane.main --port 8000
```

| Variable | Meaning |
|---|---|
| `CONTROL_PLANE_PIPELINES` | directory the in-memory repository is seeded from (default `examples/`) |
| `CONTROL_PLANE_ENGINE_TOKEN` | bearer token the engine presents to post manifests |
| `CONTROL_PLANE_CORS_ORIGINS` | comma-separated origins; empty means same-origin only |
| `CONTROL_PLANE_DOCS` | `0` disables `/docs` |

Storage is in-memory and seeded from `examples/`, which is what a developer and
the tests run against. A deployment substitutes a Bitbucket-backed pipeline
repository and a vault-backed secret store; the routers do not change, because
each depends on a protocol in `stores.py` rather than on a database.

## Contract

`/v1` is the versioned surface the UI codes against. `/health` sits outside it
deliberately: a liveness probe is not part of that contract and must not move
when the contract versions.

OpenAPI is a published artifact, not a by-product — the UI's client types are
generated from it, so it can be dumped without a running server:

```sh
etl-control-plane --openapi > ui/src/api/openapi.json
```

Engine validation failures are returned in the shared error envelope
(`{stage, errors: [{code, path, message, details}]}`) with status 422. The
editor highlights a field from `path` and keys behaviour off `code`; a second
error shape would force the UI to understand two.

Run the tests from the repository root (`python -m pytest`) or from this
directory.
