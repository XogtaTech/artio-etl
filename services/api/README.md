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
