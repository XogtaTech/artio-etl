# services/api/

**Control-plane API** — the backend the UI talks to. It never runs pipelines; it mediates everything around them:

- **Connections registry** — named connections (JDBC/ODBC/file landing zones). Credentials live here (vault-backed), never in pipeline JSON. Pipeline definitions reference connections by name only.
- **Schema discovery** — receives "resolve columns for this block" requests from the UI, spins up an **on-demand Spark driver** (decision: no long-running metadata service), which uses JDBC/ODBC metadata for databases or Cobrix for copybook/EBCDIC layouts, and returns `[{name, type}]` for the block's column panel.
- **Bitbucket integration** — commits pipeline JSONs on save (branch/PR per repo policy), lists and fetches pipelines for the UI, holds the Bitbucket access token.
- **Runs** — records run manifests emitted by the engine (pipeline, JSON commit SHA, parameters used, counts, durations, outcome) and serves them to the Runs screen. Triggering itself is owned by **Raaga** — the engine is a Raaga job; this API does not schedule anything.

Implementation is not started; this area defines its responsibilities.
