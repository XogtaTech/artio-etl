# pyspark/setup/

> **After the integration into artio-etl.** `engine` install, `doctor.py` and the
> Spark/Iceberg build scripts are current: paths resolve the repository's own
> `schemas/` and `examples/`, and the engine reads the same pipeline schema as
> `artio-etl`. The image's `api` role and the compose file's `api` service run
> the maintained control plane, `services/api/control_plane.py`. `e2e.sh` and
> the compose file's `e2e` service are **not ported**: they were written for
> the archive's `services/api/src` control plane, whose run-ingestion API the
> maintained one does not have. Treat them as a starting point, not as a
> working lifecycle check.
> Run from the repository root: `bash pyspark/setup/install.sh`,
> `python pyspark/setup/doctor.py`.

**Environment-aware installer.** Run it wherever the platform should live; it detects where it's running and downloads/installs everything needed for that environment:

- Spark 4.2 runtime and required JARs — Cobrix (EBCDIC/copybook), Iceberg & Delta runtimes, JDBC drivers.
- The API service (control plane).
- The UI bundle (built React app).
- Configuration wiring: catalog endpoints (Polaris / Unity Catalog), Bitbucket repo + token config, connection store.

The same installer logic adapts per target — local dev box, on-prem server, cloud VM/cluster — choosing what to provision and how services are wired based on environment detection. Goal: a clean machine goes from nothing to "design → commit → run" with one setup invocation (spec §8, milestone M6).

## What's here

| File | Purpose |
|---|---|
| `install.sh` | provisions a host: venv, dependencies, UI bundle, `engine.env` |
| `doctor.py` | reports whether a machine can run pipelines, and what is missing |
| `e2e.sh` | walks the whole lifecycle and asserts each step's outcome |
| `Dockerfile` | one image running the engine or the control plane, as a non-root user |
| `docker-compose.yml` | the local stack, and the end-to-end check against the same image |
| `entrypoint.sh` | selects the container's role (`api`, `engine`, `doctor`, `e2e`, `healthcheck`) |
| `resolve_packages.py` | resolves `ETL_ENGINE_PACKAGES` into the Ivy cache at build time |

## Installing on a host

```sh
bash setup/install.sh
source setup/engine.env
python setup/doctor.py
```

The installer **detects rather than assumes**: the JDK it finds, the Spark
version pyspark actually installed, and the Scala suffix read off Spark's own
jars. Pinning those would mean editing the installer for every upgrade, and
getting one wrong produces a class-load failure that reads like a code defect.

It writes `setup/engine.env` with `JAVA_HOME`, the worker interpreter, and
`ETL_ENGINE_PACKAGES` — the Maven coordinates the session builder applies. Two
knobs are deliberately left to the operator:

- `ETL_ENGINE_ICEBERG_VERSION` — no Iceberg release targets every Spark line on
  the day it ships, and a runtime built for a different minor fails at class
  load. Naming the version is a decision, not a default.
- `CONTROL_PLANE_ENGINE_TOKEN` — run ingestion stays closed until it is set.

For Spark 4.2 before an Iceberg release is available, build the pinned upstream
PR revision outside the repository and pass its path to the installer:

```sh
JAVA_HOME=/path/to/jdk-21 setup/build-iceberg-spark42.sh /opt/etl-engine/jars
ETL_ENGINE_ICEBERG_JAR=/opt/etl-engine/jars/iceberg-spark-runtime-4.2_2.13-ea73769.jar \
  bash setup/install.sh
```

The generated `engine.env` retains the JAR path and the runtime session loads it
before catalogs are configured. Do not also set `ETL_ENGINE_ICEBERG_VERSION` or
put an Iceberg runtime in `ETL_ENGINE_PACKAGES`. This artifact is commit-pinned and
validated locally, but remains unreleased; replace it with the
Maven release when upstream ships Spark 4.2 support.

`doctor.py` separates required checks (Python, JDK, pyspark, the contracts, the
examples) from optional ones (Cobrix, Iceberg, a reachable control plane), so a
design workstation reports healthy without a table format installed. `--json`
makes it a health endpoint or a CI gate.

## Catalogs

A pipeline names a catalog; a catalogs file says what the name means:

```json
{
  "catalogs": {
    "polaris_prod": {
      "kind": "iceberg-rest",
      "uri": "https://polaris.example.com/api/catalog",
      "warehouse": "prod",
      "token": "${POLARIS_TOKEN}"
    },
    "lake": { "kind": "iceberg-hadoop", "warehouse": "/data/lake" }
  }
}
```

Kinds: `iceberg-rest` (Polaris), `unity`, `iceberg-hadoop`, `delta`. A
secret-shaped value must be a `${VARIABLE}` reference — an inline token is
refused, so this file can live in configuration management beside the pipelines
without holding anything worth stealing. Pass it with
`etl-engine run --catalogs-file`; the configuration is applied when the session
is built, because a jar cannot join a running JVM and a catalog configured late
does not exist at write time.

The file is read strictly. An entry takes `kind`, `uri`, `warehouse`,
`token`, `credential`, `egress` (`protected` or `permitted`, the egress
statement for revealed columns, see
[docs/REVEAL.md](../../docs/REVEAL.md#egress)) and `options`; any other key
is refused before a session is built, naming the entry and the key
(`catalogs entry "lake": unknown key "warehous"`). Any other Spark or Iceberg
catalog setting goes under `options`, which pass through to
`spark.sql.catalog.<name>.<key>`, with one exception: an option that turns
off verifying the catalog server's certificate (a key containing
`skip-verify`, `skip_verify` or `insecure`) takes `true` or `false` in any
case, anything else being refused. `true` is the catalog owner's choice: it
is allowed, warned on stderr and recorded in the run manifest's
`catalogTls`. A file that is not an object of catalogs (`null`, a list, an
unreadable file) is an error, never taken for no catalogs. This format is
the PySpark engine's own; the Go engine's catalogs file is described in the
top-level README.

## The container image

`Dockerfile` builds one image for the engine and the control plane. It runs as
uid 10001 (`artio`), never as root: the interpreter, virtualenv and source are
root-owned and read-only to it, and it writes only its home (`/home/artio`, the
Ivy cache the build fills so a start needs no Maven Central) and the working
directory `/opt/etl-engine` (pipelines the API saves into `examples/`, and the
`metastore_db` a local Hive run creates). A volume mounted for either must be
writable by uid 10001.

```sh
docker compose -f pyspark/setup/docker-compose.yml up --build api
curl http://127.0.0.1:8000/health
docker run --rm <image> engine validate --file examples/customer_dim_load.pipeline.json
```

Compose publishes the API on `127.0.0.1:8000` only. The control plane
authenticates nobody and answers only loopback `Host` headers
(`services/api/README.md`). To use it from another machine, run an
authenticating proxy (oauth2-proxy, Pomerium) on the same host in front of
`127.0.0.1:8000`, and set `ARTIO_ETL_ADMIN_GROUP` and, to the gateway of the
container's network, `ARTIO_ETL_TRUSTED_PROXIES`; do not change the mapping
to `8000:8000` or `0.0.0.0:8000:8000`, which publishes an unauthenticated API
on every interface. The image's `HEALTHCHECK` probes `/health` when the
container serves the API and reports healthy for an engine or doctor run.

## The end-to-end check

```sh
docker compose -f setup/docker-compose.yml run --rm e2e   # containerised
source setup/engine.env && bash setup/e2e.sh              # on a host
```

It walks what a user walks — validate, plan, dry-run, serve, save through the
API, run, ingest the manifest — and asserts an observable outcome at each step
rather than an exit code, because a command that exits 0 having done nothing is
exactly the failure this exists to catch. Among other things it proves that a
stale save is refused with the current SHA, that an invalid document is rejected
whatever the SHA says, that a connection listing contains no credential, and
that unauthenticated manifest ingestion returns 401.

The `e2e` service builds the same image as `api`, so the check runs against the
artifact a deployment would ship rather than a separately assembled test rig.

Whether the run's *write* succeeds depends on the catalog the environment
provides; the check requires only that the outcome is recorded in a
schema-valid manifest, which is the part that must hold everywhere.
