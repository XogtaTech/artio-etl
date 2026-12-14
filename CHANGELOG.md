# Changelog

## Unreleased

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
- artio-etl requires artio-secrets at a pseudo-version of the artio-ingest
  change that introduced this; a release pins it to the artio-secrets tag.
