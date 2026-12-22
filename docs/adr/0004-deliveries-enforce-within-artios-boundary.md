# 0004 — Deliveries enforce within Artio's boundary

- **Status**: Accepted
- **Date**: 2026-12-20
- **Affects**: `internal/deliver`, `internal/runner` (the commit step),
  `internal/manifest`, `docs/DELIVER.md`; `internal/egress` and the PySpark
  engine's `etl_engine.egress` (egress of revealed values, below)

## Principle

Artio enforces rules within its own product and leaves the policy of systems
upstream and downstream to their owners. Where a customer's system is set up
in a way Artio would not choose, Artio makes the choice visible in its own
evidence rather than forbidding it.

## Context

A delivery (contract 1.13) writes to a system the customer owns: a database
table, a file server, a Kafka cluster. An external review found two places
where the run's account of a delivery could be wrong or incomplete:

1. **A commit whose answer is lost.** A delivery's commit is a request to
   the destination. If the connection drops after the destination committed
   but before its answer arrived, the run saw an error, recorded the delivery
   as `aborted` and marked the failure retryable. A retry would then append
   the same rows a second time.
2. **Kafka transport.** `tls` was read as true only for `1` or `true`; any
   other value, a typo included, meant plaintext. A run that reveals columns
   could send clear values, and with `PLAIN` a password, over plaintext
   without the evidence saying so.

The fixes that suggest themselves reach into the customer's systems: a
receipt or idempotency table in the destination database so a commit can be
reconciled, or refusing a broker that is not on TLS. Both put Artio's rules
on systems Artio does not own.

## Decision

**Commit outcome.**

- Every delivery has a delivery id, `<pipeline>/<run id>/<target index>`,
  recorded in the run's evidence.
- A commit the destination refused (a Postgres error, a SQL Server error
  number, a file rename that did not happen) is `aborted`, and the run may be
  retried as before.
- A commit whose answer was lost is reconciled only from what the
  destination already shows by Artio's own staging, and nothing else:
  a file delivery's staging name is consumed by the commit's rename, so
  removing it settles the outcome (removed: not committed, and a late rename
  can no longer happen; gone with the final name present: committed).
- A database or Kafka commit whose answer was lost cannot be settled that
  way: the rows cannot be told apart from rows already in the table, and a
  topic keeps nothing to look up. Artio creates no receipt table, key or other
  object in the destination to make it possible. The delivery is recorded as
  `commit_unknown` with code `DELIVERY_COMMIT_UNKNOWN`, never `aborted`, and
  the failure is not retryable; the message names the delivery id and asks
  the operator to check the destination.
- A run whose later commit fails after an earlier delivery committed is not
  retryable either, unless every committed delivery is safe to make again by
  its own nature (a file that replaces). Artio does not reach into the
  destination to make a retry safe; it says when one is not.

**Kafka transport.**

- `tls` is a strict boolean: absent is false; `true`, `false`, `1` or `0`
  in any case; anything else is a configuration error. A `tls_ca` without
  `tls` true is a configuration error too, since it can only mean TLS was
  intended. TLS always verifies the brokers' certificates and names; there is
  no setting that skips it. These are rules about Artio's own configuration.
- How the customer's broker is secured is the customer's decision. A
  delivery over plaintext, with `PLAIN` or with revealed columns, is made.
  The run records `transport` (`tls` or `plaintext`) and `carriesRevealed` on
  the delivery, and a run that delivers revealed columns over plaintext
  prints a warning.

**Database transport** (added 2026-12-21, pentest B-06). The same rule for
a database delivery: each dialect's TLS setting (postgres `sslmode`,
sqlserver `encrypt` and `TrustServerCertificate`, oracle `SSL` and
`SSL VERIFY`, db2 `Security`) is read strictly, an unknown or malformed
value refused as Artio's own configuration; Artio's own default no longer
chooses plaintext (postgres unset is the driver's `prefer`, not `disable`).
The customer's choice of plaintext or an unverified certificate is made,
recorded as `transport` (`tls-verified`, `tls-unverified`, `plaintext`) with
`transportSetting`, and warned about when the run reveals columns.

## Consequences

- The evidence no longer says `aborted` for a delivery the destination may
  hold, and nothing retries such a run blindly. Resolving `commit_unknown`
  for a database or Kafka delivery is an operator's step.
- A customer who wants an automatic answer for databases can add their own
  idempotent design (for example a unique key the table enforces); Artio
  does not impose one.
- The reverse-delivery entry point in artio-ingest (`artio-run reverse`)
  follows the same rule for Kafka: strict `tls`, recorded transport, no
  refusal of the customer's broker setup.

## Egress of revealed values

Where Artio sends a value it revealed is Artio's own rule, not a judgement of
the customer's system: the clear value exists only because Artio asked a
vault for it. So artio-etl refuses, rather than records, a revealed column
bound for a destination the environment has not stated is on premises. It is
the rule Artio Run applies to a reverse contract, on the same connections
file, applied to every target of every document artio-etl or the PySpark
engine runs:

- A delivery may receive a revealed column when its connections entry says
  `"egress": "permitted"`, or when it is a `file` connection whose base is an
  absolute path on a local disk of the run host and its entry does not say
  `protected`. Database, Kafka, SFTP, object-store and relative-path
  connections are protected until stated.
- "A local disk" is decided by the filesystem, not the path (2026-12-21,
  pentest B-01/E-7): a base or delivery directory on a network or FUSE
  filesystem, or one not recognised as a local disk, is protected, and it is
  checked by the open directory's descriptor at delivery, again just before
  the file is made visible. A delivery's path is opened beneath the base
  without following symbolic links. These are Artio's own rules about where
  it writes clear values; a customer who mounts a share there states
  `"egress": "permitted"` for it, which is honoured.
- A lake table, in a catalog or landed under `--warehouse`, and a quality
  gate's dead letter, may receive one only when its catalogs entry says
  `"egress": "permitted"`. A landed table has no entry and never does.
- `--egress protected` (`$ARTIO_EGRESS`) tightens every destination; nothing
  a run says loosens one.
- A revealed column that decides which rows a destination receives, how
  many or in what order (a filter, `having`, a join key, a grouping key, a
  `distinct` aggregate, a window's partition or order, a generator, a quality
  rule that quarantines or fails, a `rowCount` guard on a node one of those
  decided) is an oracle on the clear value even when the destination never
  receives the column, so it is refused for a protected destination too
  (pentest B-02, 2026-12-21). Tainting the information flow through every
  predicate was the alternative; refusing the position is simpler to reason
  about and leaves nothing to an analysis that could miss a path.
- The check runs in `validate` and in `run` before the vault is asked and
  before a source is opened, and names every revealed column and every
  deciding position.

What is refused is Artio sending clear values; how the destination is set up
is still the owner's choice, and a Kafka transport is still recorded rather
than refused. Spark SQL a user runs in their own session with
`artio_detokenize` or `artio_decrypt` is outside Artio's boundary: Artio does
not see where its result goes, and the docs say so rather than police it. The
vault's grant and audit apply either way.
