# Changelog

## Unreleased

### Changed

- The Snowflake driver moves from `github.com/snowflakedb/gosnowflake`
  v1.19.1 to `github.com/snowflakedb/gosnowflake/v2` v2.4.1, clearing
  CVE-2026-86597 (GO-2026-6665; authentication tokens and query-result keys
  could reach driver logs), which is fixed only in the v2 line (v2.2.0).
  Connection strings are unchanged. From v2.3.0 the driver leaves OCSP
  revocation checks off unless the DSN sets `ocspFailOpen`.

## v1.4.2

### Fixed

- Seven conformance cases were never generated, because a repeated key in
  the case generator's table kept only its last entry: `concat` with three
  arguments, with a NULL and with an empty string, `reverse` of a non-ASCII
  string, `repeat` zero times, and two `last_day` dates. They are back, and
  agree with Spark 4.2: 2,099 cases. The generator now refuses a key written
  twice, and CI checks the committed cases match the generator.

### Changed

- go-oidc v3.10.0, which uses go-jose v4: go-jose v3 is no longer linked
  into any binary.
- Editor toolchain: vite 6.4.6, vitest 4.1.12; fast-uri 3.1.9 in the
  shipped bundle.

## v1.4.1

### Changed

- The editor's development server proxies `/v1` to `ARTIO_ETL_API` when it
  is set (default `http://127.0.0.1:8000`), so the API can run on another
  port, as the platform demo does when 8000 is taken.

### Fixed

- EBCDIC file sources on Windows: a `file:///C:/...` connection URL was
  joined as `\C:\...`, which Windows refuses, so no EBCDIC file could be
  read there. The slash before a drive letter is dropped, and a host other
  than `localhost` is read as a UNC share.

## v1.4.0

### Upgrade notes

- **Breaking: secrets are read from files by default.** A connections file's
  `urlRef` / `propertiesRef` and a catalogs file's `propertiesRef` of the form
  `env:NAME` are read from the owner-only file (mode 0400 or 0600) that
  `NAME_FILE` names; the plain variable `NAME` is now refused at startup with
  an error that names `NAME_FILE` and the opt-in. So are the secret backends'
  own `VAULT_TOKEN`, `VAULT_SECRET_ID`, `AWS_SECRET_ACCESS_KEY`,
  `AWS_SESSION_TOKEN` and `AZURE_CLIENT_SECRET`. **One-line opt-out:** run
  with `-allow-env-secrets`, or set `ARTIO_ALLOW_ENV_SECRETS=1`; each
  variable used is then warned about once.
  - `NAME` and `NAME_FILE` both set is refused in every mode.
  - `-require-secret-files` / `ARTIO_REQUIRE_SECRET_FILES` are accepted, are
    the default, and win over the opt-in when both are given.
  - Not covered: variables a library reads for itself, such as `PGPASSWORD`
    or the cloud SDKs' own.
- Decimals wider than 18 digits are now decimals, not text or errors (see
  Added): Oracle and Snowflake `NUMBER(19..38,0)` read as `decimal(p,0)`,
  SQL Server `money` as `decimal(19,4)`, and Parquet/Iceberg writes store a
  decimal past 18 digits as `FIXED_LEN_BYTE_ARRAY`, as Spark and Iceberg's
  Java writer do. A pipeline that relied on the old text form will see the
  type change.

### Added

- Decimals up to 38 digits. A 128-bit unscaled value carries any decimal
  wider than an int64; narrow decimals (p <= 18) keep their int64 paths.
  Arithmetic follows Spark's rules with `allowPrecisionLoss` (result types for
  `+ - * / %`, one HALF_UP rounding, `NUMERIC_VALUE_OUT_OF_RANGE` on
  overflow); `sum` and `avg` take Spark's result types, capped at 38. Casts,
  comparisons, `round`/`abs`/`negative`, `hash`, `to_number`/`to_char` and
  CSV carry wide values. Iceberg/Parquet `Decimal128` cells are read word for
  word, JDBC and every CDC driver parse up to 38 digits, and the Parquet
  writers store `INT32` to 9 digits, `INT64` to 18 and
  `FIXED_LEN_BYTE_ARRAY` past that. Conformance: 97 scalar and 5 aggregate
  cases over `decimal(19..38)`, pinned from Spark 4.2.0. Design and
  before/after numbers: `docs/design/decimal38.md`.
- `docs/ARCHITECTURE.md` maps the packages, and a test
  (`internal/archcheck`) fails when an engine layer imports one above it.

### Fixed

- Join filter pushdown: the planner inferred `key IS NOT NULL` for a join and
  routed a join's declared filters into the scan of the block they name even
  when another target, join or the other side of a self-join read the same
  block, so that consumer silently lost rows (a target reading the block lost
  its null-keyed rows). Filters are no longer pushed through a node with more
  than one consumer; they stay where they are declared.

### Changed

- Package split, no behaviour change: the engine is `cdcserve -> runner ->
  plan -> execute`, with window evaluation in `window`, and the large files
  of `runner`, `sources`, `targets`, `aggregate` and `predicate` split by
  responsibility. Every package is under `internal/`.
- Requires artio-ingest's artio-secrets v1.2.0 (was a pseudo-version of the
  change that introduced secrets from files).
