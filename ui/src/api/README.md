# ui · api/

Typed client for the control-plane API (`services/api/`). Endpoints the UI consumes:

- **connections** — list named connections for source pickers.
- **discovery** — request column resolution for a block (POST source config → `[{name, type}]`, backed by the on-demand Spark driver).
- **pipelines** — list / fetch / save (save = commit JSON to Bitbucket via the API).
- **runs** — run history + manifests for the Runs screen.

No Spark, no git, no credentials in the browser — everything sensitive stays behind the API.
