# Authorised reads: revealing a protected column

A lake loaded by Artio holds protected values: card numbers as Artio Custody
vault tokens (`vault-token`) and identities sealed under each person's key by
Artio Keyring (`encrypt`). A pipeline that needs the clear value, a chargeback
reconciliation, a fraud review, a regulator's extract, declares it on the
column with `reveal` (contract 1.12). Both engines read the same document.

The design, who may reveal, how the vault checks it and what it audits, is
[ADR 0004 in artio-ingest, "the reverse path"](https://github.com/xogtatech/artio-ingest/blob/main/docs/adr/0004-the-reverse-path.md).

## The column property

```json
{ "name": "card_number", "type": "string", "keep": true,
  "reveal": { "protection": "vault-token", "purpose": "chargeback", "class": "pci" } }

{ "name": "email", "type": "string", "keep": true,
  "reveal": { "protection": "encrypt", "purpose": "chargeback", "class": "pii",
              "subjectColumn": "customer_id", "subjectType": "customer" } }
```

| Field | |
|---|---|
| `protection` | `vault-token` (revealed by Artio Custody) or `encrypt` (opened by Artio Keyring) |
| `purpose` | the declared purpose; the vault's grant must allow it |
| `class` | the column's data class (`pci`, `pii`, `phi`); the grant must cover it |
| `column` | the column as the grant names it. Default: `<source table>.<name>`, or `<block name>.<name>` when the source has no table |
| `subjectColumn`, `subjectType` | `encrypt` only: the declared column holding the subject, and the subject type the extract used. The vault is sent `<subjectType>:<value>` |

The value is revealed where the block reads it, before the block's
transforms, its quality rules, joins and targets, so all of them see the
clear value. A predicate on a revealed column in a downstream passthrough or
join is applied after the reveal and is never pushed into the source read,
where the column still holds tokens.

Refused when the document is validated, before anything is read:

- `pseudonymize` and `mask`: irreversible by design, there is no clear value.
- `fpe`: reversed by Artio Custody with the deployment's key, which is not
  served yet; the engine will not hold that key itself.
- A revealed column not declared `string`.
- A block `filters` entry naming a revealed column: block filters are applied
  at the source, to the protected value. Filter in a passthrough instead.
- `encrypt` without `subjectColumn` and `subjectType`, a subject column the
  block does not declare, or one that is itself revealed; `vault-token` with
  either.
- A `cdc` block.

## Egress

A revealed value is clear, and clear values stay on premises. A target may
receive a revealed column only when the environment states its destination is
on premises; anything else is refused with `EGRESS_REFUSED`, by `validate`
and by `run`, before the vault is asked for anything and before a source is
opened. This is the rule Artio Run applies to a reverse contract, on both
engines:

| Target | Receives revealed columns when |
|---|---|
| a delivery (Go engine) | its connections-file entry says `"egress": "permitted"`, or it is a `file` connection whose base is an absolute path on the run host and its entry does not say `protected`. Database, Kafka, SFTP, object store and relative paths are protected until stated: [DELIVER.md](DELIVER.md#egress) |
| a lake table in a catalog, and a quality gate's dead letter | its catalogs-file entry says `"egress": "permitted"`. Nothing else permits it, a warehouse on a local path included: the lake is where protected values live |
| a table landed under `--warehouse` (Go engine) | never: no entry describes the warehouse. Deliver clear values to a file instead |

`--egress protected` (or `ARTIO_EGRESS=protected`) holds every destination to
protected, whatever its entry says; the run's egress can only tighten. A
catalogs entry states it like a connection:

```json
{"onsite_lake": {"kind": "hadoop", "warehouse": "/srv/lake", "access": "readwrite", "egress": "permitted"}}
```

Which columns count is worked out from the document, and errs towards
revealed: the revealed column itself, any column of the block that reads the
same source column, a transform that takes a revealed column as an argument,
the columns a generator expands from one (every column of the block when
their names cannot be known), a join's columns from either side, a `USING` key
revealed on either side, an alias of a revealed column (both names), and a
grouping key or aggregate over one (`count` included). The refusal names
every revealed column the destination would receive:

```
EGRESS_REFUSED: /pipeline/targets/0: egress in reverse: iceberg table gold.cards in catalog lake is
protected (from the default, as catalogs entry "lake" does not state it is on premises); clear values
go only to a destination on premises, and this one would receive "card_number" (pci, revealed from
vault-token), "card_last4" (pci, revealed from vault-token, computed from "card_number")
```

### Revealed columns that decide rows

A destination that receives no revealed column can still learn a clear value
from which rows it receives, how many, or in what order: a filter that keeps
the cards of one issuer, a semi join on the card number, a rank ordered by
it, a count of the groups keyed on it. Each of those runs in the engine, on
the clear value. So a protected destination is also refused when a revealed
column (followed as above: its source name, an alias, a column computed from
it, a join's pass-through) appears upstream of it in any of these positions:

| Where | Position named |
|---|---|
| a block's `filters`, a join's `filters` | `filter` |
| a join's `having` | `having` |
| a join's `using` key, inner, outer, semi or anti | `join key` |
| a join's `groupBy` | `group by` |
| an aggregate with `distinct` | `distinct` |
| a column's `window.partitionBy` / `window.orderBy` | `window partitionBy` / `window orderBy` |
| a block's `generator` (how many rows a value expands to) | `generator` |
| a block's or target's quality rule, unless `onFailure` is `warn` (`quarantine` decides which rows leave, `fail` whether any do) | `quality rule` |
| a `when` guard of kind `rowCount` counting a node one of the above decided | `when guard` |

The refusal names the column, the position and its pointer:

```
EGRESS_REFUSED: /pipeline/targets/0: egress in reverse: iceberg table gold.visa in catalog lake is
protected (from the default, as catalogs entry "lake" does not state it is on premises); clear values
go only to a destination on premises; a revealed column decides which rows it receives, how many or in
what order, which tells it the clear value: "card_number" (pci, revealed from vault-token) in the
filter at /pipeline/joins/0/filters/0
```

A permitted destination is unaffected, and `validate` lists the uses in its
decisions (`decidedBy`).

A column a block reads but does not keep (`"keep": false` while another of
its columns is kept) never leaves the block, so it is in none of these
positions downstream and delivered nowhere. A join filter, HAVING or target
quality rule that names it has no such column to read: `validate` and `run`
refuse the document with `COLUMN_NOT_FOUND` (the run's failure code too, with
the pointer), naming the column, the step that names it, the block that drops
it and the pointer, before any vault is asked. A cdc block cannot reveal; the
same check covers the names its merge reads (see CDC.md). Predicates are read from the document by the
engine's own reader, so egress sees the columns the engine will evaluate:
comments, string literals, quoted identifiers with their doubled quotes,
backslash escapes and case are read as execution reads them. The Go engine
compiles each predicate with the compiler every filter, HAVING and quality rule
runs through; the PySpark engine reads it with Spark's lexer (nested comments,
raw strings, double-quoted strings), counting every name Spark may read as a
column. A predicate that cannot be read, or that reaches a column without
naming it (Spark's `*` and `IDENTIFIER(...)`), is not guessed at: every
revealed column in reach counts, and the position says so. On both engines a
parameter is one value of the predicate, never predicate text: a literal of its
declared type (or, inside a quoted string, text with its quotes and
backslashes escaped), and a placeholder in a quoted name or a comment is
refused, as is, on the Go engine, a value that would open a quoted string
with a quote (its compiler reads `'''` as a triple-quoted string), with
`INVALID_PARAMETER` naming the parameter; the Go engine still answers egress again once the parameters are in. Decide on a revealed value only for a destination on
premises; for a protected one, decide on the protected value (a block filter
runs at the source, on the token) or on a column that is not revealed.

Spark SQL a user runs in their own session, `artio_detokenize` and
`artio_decrypt` included, is not a pipeline document: where its result is
written is outside Artio's boundary and is not checked. The vault's grant and
audit still apply to every value it reveals.

## The environment

The document names no endpoint, credential or key. The run reads:

| Variable | |
|---|---|
| `ARTIO_VAULT_URI` | Artio Custody's gateway, for `vault-token` columns (the variable the extract uses) |
| `ARTIO_KEYRING_URI` | Artio Keyring, for `encrypt` columns |
| `ARTIO_REVEAL_TOKEN_FILE` | the run's workload identity token, read again for every request |
| `ARTIO_REVEAL_CA_FILE` | a CA bundle for the vaults' TLS |
| `ARTIO_REVEAL_CLIENT_CERT`, `ARTIO_REVEAL_CLIENT_KEY` | a client certificate, where a vault requires mutual TLS |
| `ARTIO_REVEAL_BATCH` | values per request, default 4096 |
| `ARTIO_REVEAL_CONCURRENCY` | requests in flight across the run, default 8 |
| `ARTIO_REVEAL_TIMEOUT` | per request, default `60s` |
| `ARTIO_ALLOW_LOOPBACK_HTTP` | `1` permits `http://` to a loopback address, for a development or test vault on the same host; `1` or unset, anything else is refused |

A vault is reached over `https://` only, its certificate and name verified.
Plain `http://` is refused, except to a loopback address (`localhost`,
`127.0.0.0/8` or `::1`, named literally; a host name is not resolved) with
`ARTIO_ALLOW_LOOPBACK_HTTP=1`, which prints a warning on stderr. Nothing
permits `http://` to another host. A missing vault address for a protection
the document uses, a vault address that breaks these rules, or a missing
token file, refuses the run before any source opens. TLS uses the estate's
floor (`ARTIO_TLS_MIN`, TLS 1.3 by default). Redirects are not followed.

**Proxies.** `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` (or their lower-case
forms) are honoured by the estate's one proxy rule (artio-ingest's
[`docs/PROXY.md`](https://github.com/XogtaTech/artio-ingest/blob/main/docs/PROXY.md);
`testdata/proxy-conformance.json` is this repository's copy of its test
vectors, which `ci/check.sh` keeps equal to artio-ingest's and the Go engine,
the local API and the reveal jar each pass) by every HTTP client of the engine: the
vaults, catalogs, the Pushgateway and the warehouses' HTTP drivers. An https
destination is reached through the proxy's `CONNECT` tunnel; TLS is end to end
and verified against the destination's name, never the proxy's. Always reached
directly, whatever the variables say: loopback, link-local and metadata
addresses (`169.254.0.0/16`, `fe80::/10`, `fd00:ec2::254`, `fd00:ec2::23`,
`metadata.google.internal`) and the in-cluster Kubernetes API
(`KUBERNETES_SERVICE_HOST`, `kubernetes.default`, `kubernetes.default.svc` and
the names under it). A malformed proxy value or `NO_PROXY` entry, or both
spellings of a variable set to different values, is refused before anything
runs (`INVALID_PROXY`, naming the variable, never repeating the value). A proxy
in use is warned once on stderr (credentials shown as `REDACTED`) and recorded
in the run's result and detail file as `proxy`: `scheme://host:port` with any
credentials as `REDACTED` (both, as `https:<a> http:<b>`, when `HTTPS_PROXY` and
`HTTP_PROXY` differ), or `null` for direct connections. On Spark the reveal jar
applies the same rule to its own client (see
[pyspark/README.md](../pyspark/README.md#authorised-reads-reveal)).

The token is the identity the vault grants against, a short-lived signed
token issued to the run (Artio Orchestra's per-run token, or the platform's
own workload identity). It is the only thing the engine presents; the engine
holds no vault credential and no key.

## Requests

Values are sent in batches, each distinct value (for `encrypt`, each
distinct subject and value) once per batch; nulls and empty strings are not
sent and stay as they are.

A block's batches are revealed several at a time
(`max(2, ARTIO_REVEAL_CONCURRENCY)`) while the source reads ahead, and a
batch's revealed columns at once, so each vault is kept busy while the source
decodes and the target writes; the batches are handed on in the order they were
read. `ARTIO_REVEAL_CONCURRENCY` stays the one bound on requests in flight
across the run.

The run's result carries, under `reveal`, one entry per revealed column: the
`cells` revealed, the values `sent` to the vault after each batch's
deduplication, and the `requests` that carried them. They are the run's side
of the vault's audit: the vault's `reveal` lines whose `query_id` is the run's
`runId` number `requests` allowed lines, and their `requested` and `returned`
add up to `sent`.

```
POST {ARTIO_VAULT_URI}/v1/reveal/detokenize
Authorization: Bearer <token>
{"purpose": "chargeback", "column": "raw.card_txn.card_number", "class": "pci",
 "query_id": "<run id>", "tokens": [...]}

POST {ARTIO_KEYRING_URI}/v1/reveal/decrypt
{"purpose": ..., "column": ..., "class": ..., "query_id": ..., "subjects": [...], "values": [...]}
```

Both answer `{"values": [...]}` in the order asked. `query_id` is the run id
in the run's result, so the vault's audit line for the request joins to the
run.

## Failure

The run fails closed. A protected value is never written as if it were clear
and never replaced by a null.

| What happened | Run failure code | Retryable |
|---|---|---|
| The vault refused: no grant, wrong purpose, column or class, a limit reached, an invalid or expired token (401, 403), an erased subject (410), a token the vault does not hold (422) | `REVEAL_REFUSED` | no |
| The vault could not be reached, timed out, or answered with the wrong number of values or a null | `REVEAL_FAILED` | yes |
| A value whose subject column is null or empty | `REVEAL_FAILED` | no: the data has to change |

Connection errors, 429, 502, 503 and 504 are retried inside the request:
four attempts at most, backing off from 250 ms and honouring `Retry-After`,
within 90 seconds per batch. Nothing else is retried. The failure message
names the column, the HTTP status and the vault's reason code; it never
carries a token, a subject or a value.

## Accounting

Beside the counts under `reveal` (above), the run's result carries `reveals`:
for each revealed column, what the run asked of its vault, by request id, so
the run joins the vault's audit line by line. A failed run carries what was asked before it failed and
the request that failed.

```json
"reveals": [
  {"block": "df_cards", "name": "card_number", "column": "raw.card_txn.card_number",
   "protection": "vault-token", "purpose": "chargeback", "class": "pci",
   "requests": 3, "values": 9000,
   "requestIds": ["9f1c...", "a2b4...", "c7d0..."]},
  {"block": "df_cards", "name": "email", "column": "crm.customer.email",
   "protection": "encrypt", "purpose": "chargeback", "class": "pii",
   "requests": 1, "values": 120, "requestIds": ["d1e2..."],
   "failure": {"code": "REVEAL_REFUSED", "status": 403, "reason": "volume", "requestId": "e5f6..."}}
]
```

| Field | |
|---|---|
| `column` | the label every request carried, as the grant names it |
| `requests` | requests the vault answered with values |
| `values` | the values those requests carried (each distinct value of a batch once) |
| `requestIds` | the vault's `X-Request-Id` of each answered request, in the order the answers arrived; at most 10,000, with `"requestIdsTruncated": true` beyond that (the counts stay exact) |
| `failure` | the first request that failed for the column: its failure code, HTTP status, the vault's reason code and request id |
| `refusedRequestIds` | the ids of every request that failed. Batches are revealed several at a time, so more than one can be refused; the run's error message names one of them |

The request ids join the run to the vault's audit lines (`request_id`), and
`query_id` on those lines is the result's `runId`. The accounting never holds
a value, a token or a subject.

## Running it

```bash
export ARTIO_VAULT_URI=https://custody-gateway.internal:8443
export ARTIO_KEYRING_URI=https://keyring.internal:18090
export ARTIO_REVEAL_TOKEN_FILE=/run/artio/identity/token
artio-etl run --file reveal_cards.pipeline.json \
              --catalogs-file catalogs.json --connections-file connections.json
```

The tests are `internal/reveal` (the client against a fake vault),
`internal/runner/reveal_test.go` (a document read from an Iceberg table,
revealed, filtered downstream, delivered to a local directory, and refused),
`internal/egress` (the egress rule, the shared case list
`testdata/egress/conformance.json` and the column tracking) and
`cmd/artio-etl/egress_test.go` (`validate` and `run` refusing each protected
destination with no vault request, and delivering to permitted ones).

## On Spark

The PySpark engine reads the same document and calls the same endpoints. Its
reveal runs on the JVM, in the Artio reveal jar (`jvm/reveal`), which also
gives Spark SQL `artio_detokenize` and `artio_decrypt` for notebooks and
`spark-sql`. The jar runs on Spark 3.5 and 4 without a Python worker:
no value goes through Python on the way. Building it, configuring a session
and the platform floor are covered in
[pyspark/README.md](../pyspark/README.md#authorised-reads-reveal).
