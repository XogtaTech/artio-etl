# 0004 — Deliveries enforce within Artio's boundary

- **Status**: Accepted
- **Date**: 2026-12-20
- **Affects**: `internal/deliver`, `internal/runner` (the commit step),
  `internal/manifest`, `docs/DELIVER.md`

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
