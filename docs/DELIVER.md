# Deliveries: sending a block's rows outside the lake

A target may deliver its block's rows to a destination outside the lake
instead of writing a table (contract 1.13): an existing database table, a
file on a local directory or an SFTP server, or a Kafka topic. Combined with a
column's [`reveal`](REVEAL.md), this is a reverse pipeline: read protected
lake data, reveal it under a vault grant, and deliver the clear values
on-premises, a card processor's settlement file or a regulator's extract.
The design is
[ADR 0004 in artio-ingest, "the reverse path"](https://github.com/xogtatech/artio-ingest/blob/main/docs/adr/0004-the-reverse-path.md),
sections 5 to 7.

Deliveries run on the Go engine (`artio-etl run`). The PySpark engine refuses
a document with a delivery target at validation
(`DELIVERY_REQUIRES_GO_ENGINE`).

## The target

A delivery target carries `block`, `deliver` and optionally `when`, and
nothing else: no `format`, `catalog`, `table`, `load`, `quality` or
`guarantees`. A quality gate belongs on the block, since a target gate's dead
letter would land clear values in the lake.

```json
{"block": "out", "deliver": {"connection": "settlement_pg", "kind": "database",
  "table": "settlement.chargebacks", "mode": "append"}}

{"block": "out", "deliver": {"connection": "settlement_files", "kind": "file",
  "path": "chargebacks/${business_date}.csv", "format": "csv", "mode": "create"}}

{"block": "out", "deliver": {"connection": "settlement_files", "kind": "file",
  "path": "x.txt", "format": "fixed-width",
  "widths": {"txn_id": 12, "card_number": 19}, "mode": "replace"}}

{"block": "out", "deliver": {"connection": "settlement_kafka", "kind": "kafka",
  "topic": "chargebacks", "key": "txn_id"}}
```

| Field | Kinds | |
|---|---|---|
| `connection` | all | an entry in the connections file; never a URL or a credential |
| `kind` | all | `database`, `file` or `kafka` |
| `table` | database | `[catalog.][schema.]table` in plain identifiers. The table must exist: a delivery creates nothing, the team that owns it does |
| `mode` | database | `append`, or `replace`, which deletes the table's rows in the same transaction |
| `path` | file | relative to the connection's base; may carry `${param}`. An absolute path, a `..` element, a backslash or an empty element is refused, before and after the parameters are expanded |
| `format` | file | `csv`, `fixed-width` or `parquet` |
| `widths` | file, fixed-width | the width in bytes of every column of the block, and no others |
| `mode` | file | `create` (refused if the file exists) or `replace` |
| `topic` | kafka | the topic; it must exist |
| `key` | kafka | optional: the column whose value keys each message |
| `mode` | kafka | absent or `append` |

One destination (connection and table, connection and path, or topic) takes
one delivery per document.

### What each kind writes

- **database.** The block's columns are matched to the table's by name,
  exactly or else ignoring case (the database folded an unquoted name). A
  block column the table lacks refuses the run before anything is read; a
  table column the block lacks takes its default. Decimals are sent as their
  exact text, timestamps in UTC, lists, maps and structs as JSON text.
  - Postgres: `COPY` through pgx's CopyFrom on the transaction.
  - SQL Server: a bulk copy (`mssql.CopyIn`) prepared on the transaction, with
    nulls kept and constraints checked.
  - Oracle: an `INSERT` with one array bound per column (go-ora), 5,000 rows
    per statement. A bool is sent as 1 or 0.
  - DB2: multi-row parameterised `INSERT` over ODBC. DB2 needs the ODBC build,
    `go build -tags odbcsql ./cmd/artio-etl`, as DB2 sources do.
- **csv.** RFC 4180: a header row of the block's column names, CRLF line
  ends, a field quoted when it holds a comma, a quote or a line break. A null
  is an empty field.
- **fixed-width.** One record per row, ended by a line feed. Each value is
  left-aligned and padded with spaces to its column's width in bytes; a null
  is all spaces. A value longer than its width fails the run with
  `DELIVERY_REFUSED`, naming the row number, the column and the two lengths,
  never the value: a value is never truncated. A value holding a line break
  fails the same way.
- **parquet.** The Parquet target's writer: the same schema mapping,
  encodings and row groups.
- **kafka.** One message per row. The value is the row as a JSON object, the
  same object a `jsonl` line holds; the key is the key column's text, or no
  key when the column is null or none is named.

Values are rendered as the csv and jsonl targets render them (a timestamp as
RFC 3339 in UTC, a date as `YYYY-MM-DD`, a decimal exactly).

## Connections

Deliveries use the connections file `--connections-file` already names. A
`urlRef` or `propertiesRef` resolves a credential from a secrets backend
(`env:`, `file:`, `vault:`, `awssm:`, `azkv:`), so the file holds references
rather than passwords. Unless `--allow-env-secrets` is given, `env:NAME` is
read from the file `NAME_FILE` names, as for sources.

```json
{"connections": {
  "settlement_pg": {"urlRef": "env:SETTLEMENT_PG_URL", "egress": "permitted"},
  "settlement_mssql": {"url": "sqlserver://host:1433?database=settle",
                       "propertiesRef": {"user": "env:MSSQL_USER", "password": "env:MSSQL_PASSWORD"},
                       "egress": "permitted"},
  "settlement_ora": {"urlRef": "env:SETTLEMENT_ORACLE_URL", "egress": "permitted"},
  "settlement_db2": {"url": "db2://host:50000/SETTLE",
                     "propertiesRef": {"user": "env:DB2_USER", "password": "env:DB2_PASSWORD"},
                     "egress": "permitted"},
  "settlement_files": {"driver": "file", "basePath": "/srv/settlement/outbound",
                       "properties": {"file_mode": "0640"}, "egress": "permitted"},
  "settlement_sftp": {"driver": "sftp", "url": "sftp://settle@sftp.internal:22/outbound",
                      "propertiesRef": {"password": "vault:secret/data/settle#sftp_password"},
                      "properties": {"known_hosts": "sftp.internal ssh-ed25519 AAAA..."},
                      "egress": "permitted"},
  "settlement_kafka": {"driver": "kafka",
                       "properties": {"brokers": "kafka1.internal:9093,kafka2.internal:9093",
                                      "sasl_mechanism": "SCRAM-SHA-512", "tls": "1"},
                       "propertiesRef": {"username": "env:KAFKA_USER", "password": "env:KAFKA_PASSWORD"},
                       "egress": "permitted"}
}}
```

| Kind | Connection |
|---|---|
| database | `url` (or `urlRef`) with the dialect's own scheme, exactly as for a database source: `postgres://`, `sqlserver://`, `oracle://host:port/SERVICE`, `db2://host:port/DB`. `user` and `password` may be properties. TLS is the dialect's own URL setting, read strictly ([below](#database-transport)). Other dialects are refused for delivery |
| file, local | `driver: "file"`, `basePath` an existing directory |
| file, SFTP | `driver: "sftp"`, `url` (or `urlRef`) `sftp://user@host:port/base/dir`; `password` or `private_key` (PEM, with `private_key_passphrase` if it is encrypted); `known_hosts` required |
| kafka | `driver: "kafka"`; `brokers` (comma separated); optional `sasl_mechanism` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`) with `username` and `password`; `tls` (`true`/`false`, `1`/`0`, any case; absent is false), with `tls_ca` (PEM) for a private CA; `transaction_timeout` (default `10m`) and `delivery_timeout` (default `2m`) |

File connections take `file_mode`, the octal permission of a delivered file
(default `0600`).

**Kafka `tls` is read strictly.** A value other than `true`, `false`, `1` or
`0` (in any case) refuses the run as a configuration error, and so does a
`tls_ca` without `tls` true; a typo never turns into plaintext. TLS always
verifies the brokers' certificates and host names, against the system roots
or `tls_ca`; there is no setting that skips it. How the broker is secured is
its owner's decision: a delivery over plaintext, with `PLAIN` or carrying
revealed columns, is made, not refused. The run records it instead: each
kafka delivery reports `transport` (`tls` or `plaintext`) and
`carriesRevealed`, and a run that delivers revealed columns over plaintext
prints a warning on stderr. Artio enforces rules within its own boundary and
leaves upstream and downstream policy to the system's owner, making the
choice visible rather than forbidden
([ADR 0004](adr/0004-deliveries-enforce-within-artios-boundary.md)).

### Database transport

A database delivery's TLS is the dialect's own setting in the connection's
URL, read strictly: a value not in the list below, a name in the wrong case,
or the same setting given twice refuses the delivery as `DELIVERY_REFUSED`
before anything is opened, naming the setting and never its value. A typo
never weakens it, and the driver's other spellings (`encrypt=mandatory`,
`SSL=enable`, `secure=1`) are refused rather than guessed at.

| Dialect | Setting | `transport` recorded |
|---|---|---|
| postgres | `sslmode` (in the URL, or in `properties`; both must agree): `disable`; `allow`, `prefer`; `require`; `verify-ca`, `verify-full`. Unset is `prefer`, the driver's default, stated explicitly so `PGSSLMODE` cannot change it | `plaintext`; what the server agreed (`tls-unverified` or `plaintext`); `tls-unverified`; `tls-verified` |
| sqlserver | `encrypt`: unset or `false` (only the login is encrypted), `disable`; `true`; `strict`. `TrustServerCertificate`: `true` or `false` | `plaintext`; `tls-verified`, or `tls-unverified` with `TrustServerCertificate=true`; `tls-verified` |
| oracle | `SSL`: `true` or `false` (unset); `SSL VERIFY`: `true` (the default) or `false`, only with `SSL=true`. `ENCRYPTION=REQUIRED` (native network encryption, which does not authenticate the server) is recorded `tls-unverified`. A `connStr` is refused: it would replace the URL's address and protocol | `tls-verified`, `tls-unverified`, `plaintext` |
| db2 | `Security=SSL`, or unset | `tls-verified` (against the connection's keystore or `SSLServerCertificate`), `plaintext` |

`require` is recorded `tls-unverified` even with `sslrootcert`: only
`verify-ca` and `verify-full` check the server's certificate in every
client. The same strict reading applies to a database source's connection,
and to mysql (`tls` or `ssl-mode`, the values mysql cdc accepts, which now
reach the driver; any other mysql URL parameter is refused, since the driver
would never see it) and clickhouse (`secure`, `skip_verify`: `true` or
`false`, `skip_verify` only with `secure=true`).

How the customer's database is secured is its owner's decision, as for
Kafka: a delivery over `plaintext` or `tls-unverified` is made, not refused.
Each database delivery reports `transport` and `transportSetting` (what it
was read from, e.g. `sslmode=prefer (unset; the driver's default); the
server declined TLS`), and a run that reveals columns and delivers them over
anything but `tls-verified` prints a warning on stderr naming the table, the
transport and the setting ([ADR 0004](adr/0004-deliveries-enforce-within-artios-boundary.md)).

**SFTP host keys are always verified.** `known_hosts` holds the content of a
known_hosts file with the server's key (hashed entries work). A server whose
key does not match, or a host it does not list, is refused before anything is
sent. The server is asked for the key types `known_hosts` holds for it.

### `egress`

`egress` is the environment's statement about where a connection leads:
`permitted` says the destination is on-premises, inside the boundary clear
values may reach; `protected` says only protected values may go there. A
document cannot declare it: it is written by the pipeline's author, who is the
one asking for the values.

artio-etl acts on it, with the rule Artio Run applies to a reverse contract,
read from the same file. A target that would receive a revealed column (one
the block reveals, or any column computed from one: see
[REVEAL.md](REVEAL.md#egress)) is held to this policy:

| Destination | Policy |
|---|---|
| a connection whose entry says `"egress": "permitted"` | permitted |
| a `file` connection whose base (`basePath`, or a literal `file://` url) is an absolute path on a local disk of the run host | permitted, unless its entry says `protected` |
| a `file` connection whose base, or the directory a file is written in, is on a network or FUSE filesystem (NFS, SMB/CIFS, 9p, Ceph, an S3 or other FUSE mount), or on a filesystem not recognised as a local disk, however the path reaches it | protected |
| a database, Kafka or SFTP connection whose entry says nothing | protected |
| a `file` connection on an object store or any url scheme (`s3://`, `s3a://`, `gs://`, `abfs://`, `abfss://`, `wasb://`, `wasbs://`, `oss://`, `http(s)://`, anything with `://`), a network share (`\\server\share`, `//server/share`, `\\?\UNC\...`, any path that starts with two slashes or backslashes, on any OS), or a relative path | protected |
| a connection the connections file does not hold (or no `--connections-file`) | protected |
| any of the above, when the run's `--egress` (or `$ARTIO_EGRESS`) is `protected` | protected |

**A local directory is a local disk.** Whether a base is on premises is
decided by the filesystem that holds it, not by how its path is spelt. The
base is inspected in `validate` and `run`; a base that does not exist yet is
judged by its nearest existing parent's filesystem, where it would be created,
and the decision says it does not exist yet (a delivery opens the base as it
is and refuses it until it does). A path that cannot be a directory (it, or a
parent, is a file) or whose filesystem cannot be read is protected. At delivery the
directory each file is written in is opened once, beneath the base, and
inspected by its open descriptor (`fstatfs`): again immediately before the
rename or link that makes the file visible, so a mount made over the
directory, or a directory swapped for a link, while the run writes does not
move the file. On Linux the local disks are ext2/3/4, xfs, btrfs, zfs, f2fs,
bcachefs, reiserfs, jfs, vfat, exfat, ntfs, tmpfs, ramfs and overlayfs; on
macOS apfs, hfs, msdos, exfat and ufs on a local mount; on Windows NTFS,
ReFS, FAT and exFAT on a fixed, removable or RAM drive, the path resolved
through links and junctions (a share or a mapped network drive is not).
Anything else
(including every filesystem on an OS where the type is not inspected) is not
taken for a local disk: a revealing delivery there is refused with
`DELIVERY_REFUSED`, naming the filesystem, unless the connection's entry
states `"egress": "permitted"`.

**A delivery's path is written beneath the base, never through a link.**
`deliver.path` is relative to the base, and each directory on it is opened
one element at a time without following symbolic links (`os.Root`, `openat`
with `O_NOFOLLOW` per element). A directory on the path that is a symbolic
link, leading outside the base or not, refuses the delivery before anything
is written. The base itself may be a link: it is the environment's setting.

A url given only by reference (`urlRef`) is never read as a base: whether a
destination is on premises is what the file states, not what a reference
resolves to. `--egress permitted` changes nothing; the run's egress can only
tighten.

A revealed column bound for a protected destination refuses the document
with `EGRESS_REFUSED`, in `validate` (given `--connections-file` and
`--catalogs-file`) and in `run`, before a reference is resolved, the vault is
asked for anything or a source is opened. The message names the destination,
why it is protected and every revealed column it would receive:

```
EGRESS_REFUSED: /pipeline/targets/0: egress in reverse: database table app.cards on connection db
is protected (from the default, as connections entry "db" does not state it is on premises); clear
values go only to a destination on premises, and this one would receive "card_number" (pci,
revealed from vault-token)
```

`validate` prints the policy of every destination that receives a revealed
column. An `egress` that is neither `protected` nor `permitted`, on an entry
or `--egress`, is `EGRESS_INVALID`. A target that receives no revealed column
is not checked. A database or Kafka delivery's transport is separate: it is
recorded and warned about, never refused (above).

## Staging, then commit

A run opens every delivery before it reads anything: it connects, checks that
the table exists and has the block's columns, that the topic exists, that a
file to be created does not exist. Each target then writes its rows to a
staging area at the destination, nothing visible under the final name. Only
after every target has been written and every quality gate has passed are the
deliveries committed, in document order. Any failure before that, a source
error, a vault refusing a reveal part-way through the stream, a value wider
than its fixed width, a cancelled run, aborts every delivery.

| Kind | Staging | Commit | On failure | After a hard crash |
|---|---|---|---|---|
| database | one transaction, begun before the first row (`replace` deletes inside it) | `COMMIT` | `ROLLBACK` | the database rolls back the open transaction when the connection drops; nothing remains |
| file, local | `.<name>.artio-partial-<run id>` beside the final name, synced to disk when written | `replace`: rename over the final name. `create`: hard link to the final name, which fails if it exists, then remove the partial. The directory is synced | the partial is removed | a `.<name>.artio-partial-<run id>` file can remain, never a file under the final name. Its name says which file and which run it belonged to; remove it |
| file, SFTP | the same partial name on the server, synced with `fsync@openssh.com` when the server offers it | `replace`: `posix-rename@openssh.com`. `create`: SFTP rename, which OpenSSH refuses when the target exists | the partial is removed | as for a local file |
| kafka | one producer transaction, transactional id `artio-etl/<pipeline>/<topic>` | `EndTransaction(commit)` | the transaction is aborted | the broker aborts the open transaction at `transaction_timeout`, and the next run under the same id fences the dead producer first |

Readers see the destination as it was until the commit:

- **Database.** Other sessions never see the delivery's rows before the
  commit. Postgres and Oracle readers see the table as it was; on SQL Server
  without `READ_COMMITTED_SNAPSHOT`, readers of the table wait for the
  delivery's locks instead.
- **File.** Nothing appears under the final name until it is complete; the
  partial is a hidden file.
- **Kafka.** A consumer must read with `isolation.level=read_committed` to
  see only committed deliveries. A `read_uncommitted` consumer (the Java
  consumer's default) also sees the records of aborted deliveries.

A `create` that finds the file already there refuses when the delivery opens,
and again at the commit if the file appeared while the run was writing; the
existing file is left as it was.

Each delivery commits atomically on its own destination; a run with several
deliveries is not one distributed transaction. If a commit fails, the
deliveries after it are aborted and those before it stay committed; the run
result says which (`deliveries[].status`). A retry would make the committed
ones again, so such a failure is not retryable unless each committed delivery
is a file that replaces.

### A commit whose answer was lost

A commit is a request to the destination, and the connection can drop after
the destination committed and before its answer arrived. Such a commit is
never reported as `aborted`. Every delivery has a delivery id,
`<pipeline>/<run id>/<target index>` (`deliveries[].deliveryId`):

| Kind | A commit the destination refused | A commit whose answer was lost |
|---|---|---|
| database | a Postgres error or a commit turned into a rollback, a SQL Server error number: `aborted`, `DELIVERY_FAILED`, retryable | `commit_unknown`, `DELIVERY_COMMIT_UNKNOWN`, not retryable |
| file, local or SFTP | the rename did not happen | reconciled on a fresh connection by content, against the commit record (`bytes` and `sha256`): the final name holding the run's bytes is `committed` (a staging name left beside it is removed); otherwise the staging name holding them is removed, and the rename did not happen and now cannot (`aborted`, retryable). Either way `reconciled` is true. Anything else, such as a final name holding a file the run did not write, is `commit_unknown` |
| kafka | | `commit_unknown`, not retryable |

A database or Kafka commit cannot be reconciled without writing something of
Artio's own into the customer's system (a receipt table, an idempotency key),
and Artio creates no objects there. `commit_unknown` is left as it is (an
abort cannot undo a commit that happened); the error names the delivery id,
and the operator checks the destination before running the pipeline again.



`--dry-run` opens no destination and writes nothing; the result lists each
delivery with status `dry-run` and the rows it would have delivered.

## The run result

`artio-etl run` prints the run's result as JSON on stdout. With
`--manifest-dir d` it also writes `d/<runId>.json` (the run manifest, in
`schemas/run-manifest.schema.json`'s shape) and `d/<runId>.detail.json` (the
result as printed). The exit code is 0 when the run succeeded and 1 when it
failed, with the result's `status` `failed` and `error.code` saying why. A
command refused before the run starts (a document that does not validate, a
connections file that does not load or whose references do not resolve)
also exits 1, with the code and message on stderr and nothing on stdout. An
unknown flag exits 2.

`deliveries` lists each delivery:

```json
"deliveries": [
  {"target": 1, "block": "out", "connection": "settlement_files", "kind": "file",
   "destination": "chargebacks/2026-12-19.csv", "format": "csv", "mode": "create",
   "rowCount": 41210, "bytes": 1873310, "sha256": "<hex>", "status": "committed",
   "deliveryId": "chargebacks_out/<runId>/1", "carriesRevealed": true},
  {"target": 3, "block": "out", "connection": "settlement_kafka", "kind": "kafka",
   "destination": "chargebacks", "rowCount": 41210, "status": "committed",
   "deliveryId": "chargebacks_out/<runId>/3", "carriesRevealed": true,
   "transactionalId": "artio-etl/chargebacks_out/chargebacks", "transport": "tls"}
]
```

`status` is `committed`, `aborted`, `commit_unknown` or `dry-run`;
`reconciled` is true when a commit's answer was lost and the status was
settled from the destination. A file delivery's `bytes` and `sha256` are its
commit record: the size and SHA-256 of the file as written. `carriesRevealed` says the run reveals columns;
`transport` is a database delivery's `tls-verified`, `tls-unverified` or
`plaintext` ([Database transport](#database-transport)), or a kafka
delivery's `tls` (always verified) or `plaintext`; `transportSetting` is the
setting it was read from. In the run manifest a
delivery is a target whose `table` is `deliver:<connection>/<destination>`.

`reveals` accounts, per revealed column, for what the run asked of the vault
(see [REVEAL.md](REVEAL.md#accounting)):

```json
"reveals": [
  {"block": "out", "name": "card_number", "column": "raw.card_txn.card_number",
   "protection": "vault-token", "purpose": "chargeback", "class": "pci",
   "requests": 11, "values": 41210, "requestIds": ["...", "..."]}
]
```

| Failure code | | Retryable |
|---|---|---|
| `DELIVERY_REFUSED` | the delivery cannot be made as declared: unknown connection, wrong driver, missing table, topic or column, an existing file in `create` mode, a value wider than its fixed width, a host key that does not match | no |
| `DELIVERY_FAILED` | the destination could not be reached, or a write or commit failed there and did not take effect | yes, unless an earlier delivery of the run committed and is not a file that replaces |
| `DELIVERY_COMMIT_UNKNOWN` | a commit's answer was lost and the destination could not confirm the outcome; the rows may be there | no: check the destination for the delivery id |
| `REVEAL_REFUSED`, `REVEAL_FAILED` | a reveal failed; the deliveries were aborted | as in REVEAL.md |
| `EGRESS_REFUSED`, `EGRESS_INVALID` | a revealed column was bound for a protected destination, or an egress setting is neither protected nor permitted; refused before anything was opened ([`egress`](#egress)) | no |

Messages never carry a value: a driver's text can quote a rejected row, so
only SQLSTATE (Postgres), the error number (SQL Server), and names the
document already holds are reported.

## Running it

```bash
export ARTIO_VAULT_URI=https://custody-gateway.internal:8443
export ARTIO_REVEAL_TOKEN_FILE=/run/artio/identity/token
artio-etl run --file chargebacks_out.pipeline.json \
              --connections-file connections.json --catalogs-file catalogs.json \
              --param business_date=2026-12-19 --manifest-dir runs/
```

## Tests

- `internal/contract/deliver_test.go`: every form parses; malformed
  deliveries are refused with a pointer; the shared schema agrees.
- `internal/deliver/deliver_test.go`: fixed-width padding, blanks and the
  overflow refusal; RFC 4180 csv; local staging, commit, abort, and `create`
  never clobbering, at open and at commit; parquet; path checks; the INSERT
  statements and Oracle arrays.
- `internal/deliver/commit_test.go`: a refused commit is aborted; a lost
  commit answer is `commit_unknown` (not aborted, not retryable, not aborted
  afterwards) or reconciled either way; a file rename whose answer was lost
  is reconciled as committed, one that did not happen as aborted with the
  staging name removed; kafka `tls` is a strict boolean.
- `internal/deliver/localdir_test.go`: a directory on the path that is a
  symbolic link, outside the base or beneath it, is never written through; a
  directory swapped for a link mid-run does not redirect the write; a
  revealing delivery to a network filesystem is refused unless its entry
  says permitted, and the filesystem is checked again before the rename;
  reconcile goes by content (a link whose answer was lost is committed, not
  retried; a final name holding another file is not the run's commit); the
  commit record carries the checksum.
- `internal/localfs`: the filesystem types taken for a local disk on Linux,
  macOS and Windows, and a temporary directory of the test host is one.
- `internal/deliver/transport_test.go` and
  `internal/sources/transport_test.go`: every dialect's TLS setting
  classified as `tls-verified`, `tls-unverified` or `plaintext`; malformed,
  aliased, wrongly cased and repeated settings refused without the value in
  the message; postgres no longer defaults to `sslmode=disable` and reads
  `properties.sslmode`; mysql `tls` reaches the driver; a revealing run over
  an unverified transport is warned about, a verified one is not; a
  negotiated postgres transport is settled from the connection made.
- `internal/runner/deliver_test.go`: a revealing run delivers clear values
  and accounts for every request; a vault refusal after the first batch was
  staged leaves no file and no partial; a failing second delivery leaves the
  first uncommitted; a `create` over an existing file is refused before the
  vault is asked; a dry run writes nothing; a commit failing after another
  delivery committed is not retryable unless that one replaces.
- `internal/egress/egress_test.go`: the egress case list shared with Artio
  Run (`testdata/egress/conformance.json`), revealed columns followed through
  transforms, generators, joins and groupings, lake tables and dead letters,
  and a url given by reference never taken for a local base;
  `localfs_test.go`: a base on (or linked to) a network filesystem, or one not
  recognised, is protected.
- `cmd/artio-etl/egress_test.go`: `validate` and `run` refuse a revealed
  column bound for an unstated database, Kafka, SFTP or `s3://` destination,
  an unstated catalog, a landed table, an entry stated protected, and a
  permitted one under `--egress protected` or `ARTIO_EGRESS=protected`, with
  no request to the vault; they allow a stated-permitted connection or
  catalog and a local directory, and `run` delivers clear values there.
- `internal/deliver/deliver_live_test.go`, against servers named by
  environment variables (each test skips without its variable):
  `ARTIO_DELIVER_PG_URL`, `ARTIO_DELIVER_MSSQL_URL`, `ARTIO_DELIVER_ORACLE_URL`
  (append invisible until the commit, a failed stream rolled back, replace in
  one transaction, a missing column refused; on Postgres, a commit the
  database took whose answer a proxy dropped is `commit_unknown` with the
  rows present, and the transport recorded as the server agreed it, run
  against a server without TLS and one with it), `ARTIO_DELIVER_KAFKA_BROKERS`
  (an aborted delivery invisible to a `read_committed` consumer and present
  to a `read_uncommitted` one; a producer left open fenced by the next run;
  revealed columns over plaintext delivered and recorded as `plaintext`),
  and `ARTIO_DELIVER_SFTP_URL` with `ARTIO_DELIVER_SFTP_PASSWORD` and
  `ARTIO_DELIVER_SFTP_KNOWN_HOSTS` (partial then rename, `create` refusing a
  file that appeared during the run, replace, wrong and unknown host keys).
  They ran against `postgres:17-alpine`, `mcr.microsoft.com/mssql/server:2022-latest`
  (a database with `READ_COMMITTED_SNAPSHOT ON`), `gvenzl/oracle-free:slim`,
  `apache/kafka:4.1.1` in KRaft mode and `atmoz/sftp` (OpenSSH 8.4). DB2
  delivery is tested by its statements only.
