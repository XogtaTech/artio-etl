# etl_engine (package root)

The engine package. `main.py` is the entrypoint (`python -m etl_engine.main --pipeline <name> --ref <git-ref>`), invoked by Artio Orchestra with run parameters from the job's additional metadata.

Modules map to the run lifecycle (see engine/README.md and docs/SPEC.md §6):

- **fetcher/** — Bitbucket fetch + JSON Schema validation + parameter substitution
- **interpreter/** — JSON → execution plan (DAG, topo order, auto-cache detection)
- **sources/** — JDBC/ODBC (ODBC only where JDBC isn't supported), file readers, Cobrix/EBCDIC
- **transforms/** — Spark SQL function application + registry argument-constraint revalidation
- **targets/** — Iceberg/Delta writers (append/overwrite/SCD2/CDC), Polaris & Unity Catalog
- **metadata/** — on-demand schema-discovery driver jobs (launched by services/api)
