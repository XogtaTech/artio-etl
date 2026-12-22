# Security Policy

## Supported versions

| Version | Status |
|---|---|
| `main` | Security fixes land here first |
| `v1.7.x` | The latest release; fixes are released as a patch |
| Older tags | Not supported; move to the latest release |

## Reporting a vulnerability

**Email: security@xogtatech.com**

Please do not open a public issue for anything exploitable. Include the
version or commit, the command (`run`, `serve`, `replay`, `maintain`, the
control-plane API, the UI), the source and catalog kinds involved, and a
reproduction if you have one: a pipeline document, the connections and
catalogs files with secrets removed, and the output.

We aim to acknowledge within 3 business days, and to publish a fix or a
mitigation within 90 days, sooner for anything being exploited. In return we
ask for coordinated disclosure. Reporters are credited unless they ask not to
be.

There is no bug bounty.

## Audits

The security reviews so far have been internal only. No independent audit or
penetration test of artio-etl has been carried out.

## What is in scope

artio-etl reads databases, files and Iceberg tables with credentials it is
given, and writes Iceberg tables and files. In scope:

- **Credential disclosure.** A password, token, key or resolved secret
  reference (`urlRef`, `propertiesRef`: `env:`, `file:`, `vault:`, `awssm:`,
  `azkv:`) appearing in a run result, a manifest, a log line, an error message,
  a metric, the `/progress` stream or a written table.
- **Injection through a pipeline document or run parameters.** A filter, a
  `${parameter}` value, an `overwriteFilter`, a column or table name that
  reaches a source database or a catalog as something other than the value or
  identifier it was meant to be.
- **Path handling.** A file source, landed target, spill directory, manifest
  directory or `file:` reference that reads or writes outside the location it
  names.
- **Hostile input files.** An EBCDIC file and copybook, a Parquet or Iceberg
  file, a Kafka record or a CDC change that causes code execution, memory or
  disk use beyond the run's `--memory` ceiling and spill directory, or a hang.
  This includes a regular expression that escapes the 3-second
  `REGEX_TIMEOUT`.
- **Catalog access.** A write through a catalog declared `access: read`, or a
  write landing in a table other than the target named.
- **Wrong data presented as right.** A refusal the engine documents (an
  unsupported feature, a decimal wider than 38 digits, a failed quality gate)
  that can be bypassed so the run succeeds with different data. The engine's
  guarantees (`exact-numbers`, `replayable`, `no-delete-files`) are in scope
  in the same way.
- **CDC exactly-once.** A crash or restart sequence that loses or duplicates
  committed changes while `docs/CDC.md` says it should not.
- **The HTTP endpoints the engine serves.** `serve`'s `/healthz`, `/metrics`
  and `/progress`, and `--progress-addr`, when they disclose more than run
  progress and metrics. They bind `127.0.0.1` unless a host is named and send
  no CORS header unless `--progress-origin` names an origin.
- **The container image and the Kubernetes manifests** in `Dockerfile` and
  `deploy/k8s`, where a default runs privileged, exposes a service, or weakens
  a network policy.

Out of scope, because they are documented trust decisions rather than defects:

- **The local control-plane API** (`services/api`). It is an unauthenticated
  development API that binds to loopback and trusts local processes
  (`services/api/README.md`). Exposing it beyond the machine is outside its
  design. A bypass of its Host or Origin checks from a browser is in scope.
- **Anyone who can edit a pipeline document, connections file or catalogs
  file.** They already choose what is read and where it is written.
- **Results that differ from Spark** where `docs/SPARK-DIFFERENCES.md` lists
  the difference. Please report a difference that is not listed as an
  ordinary issue, unless it can be used to bypass a refusal.

Also out of scope: vulnerabilities in the databases, catalogs, object stores,
Spark, PySpark or the Go and Python dependencies themselves. Report those
upstream. We will move to the fixed version; `go.sum` and the pinned
versions in `.github/workflows` and `pyspark/setup` say what we build with.
