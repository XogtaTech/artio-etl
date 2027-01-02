# Changelog

## v1.7.6

### Security

- **What the engine spills to disk is encrypted.** Under `--memory`, rows that do not fit are written
  to `--spill-dir`, and after a `reveal` those can be clear card numbers and names. They lay there in
  the clear while the run was at work, and after a run that was killed until a later one removed them. Each
  spill now has a key of its own that is only in memory (AES-256-GCM), and a file that was changed
  or cut off ends the run with an error ([docs/MEMORY.md](docs/MEMORY.md#spill-files)).
  **Look once in the `--spill-dir` of each host for `artio-etl-spill-*` of earlier versions, and
  delete them.** The PySpark engine asks Spark for the same (`spark.io.encryption.enabled`) in the sessions
  it makes with the reveal jar, and warns with `REVEAL_SPILL_NOT_ENCRYPTED` in a session that somebody else made without it.
- **The editor's local API showed the password in a connection's `url`.** `GET /v1/connections` says what
  a connection is, without credentials, and returned the `url` as it was written. It shows the scheme, the hosts and the database now.
  A password in a file that `dsn_ref` names was never shown. If your `connections.json` has passwords in a `url` and others
  could reach that API, change them.
- **The same API took `X-Forwarded-Groups` from anybody who reached it.** It is meant for one host and
  listens there alone unless it is told otherwise. Told otherwise, and with `ARTIO_ETL_ADMIN_GROUP` set, whoever reached the port could
  name their own groups and change the git remote. The header counts from a proxy on the same host, or from an
  address in `ARTIO_ETL_TRUSTED_PROXIES`. **If your proxy is elsewhere, or the API runs in a container, set that.**
  `/health` names no path any more, and the list of runs reads the newest 200 manifests and not all of them.

### Fixed

- **A reveal whose answer was lost is asked for again without being charged to the grant twice.** Each
  batch has a number, the same at each try, in both engines. It takes artio-custody v1.7.3 and artio-keyring v1.9.1; an earlier
  vault charges each try, as before.

## v1.7.5

### Added

- `serve` and `replay` honour `--memory`, `--spill-dir` and `--permit-over-budget`,
  which they accepted and ignored. A source transaction larger than its share of the
  budget is spilled to disk as it is read and applied a part of its keys at a time, in
  one Iceberg commit with its offset, so what a reader sees and what a restart resumes
  from are as before. Batches and snapshot commits are bounded in bytes as well as rows.
  One transaction of 1.43 million changes held 0.39 GB under `--memory 512MiB`, on Postgres
  and on MySQL, where it held 3.2 GB. A row larger than the budget, merge keys that do not
  fit, and for `databricks` and `snowflake` a commit or poll that must be paired in memory
  and does not fit, are refused with `MEMORY_BUDGET_EXCEEDED` before anything is committed.
  Without `--memory` nothing changes ([docs/CDC.md](docs/CDC.md#memory)).

- `run`, `serve` and `replay` remove, when they start, the spill files that a killed
  run left under `--spill-dir`, and log it. Only a directory the engine named, owned by the
  same user, whose process no longer holds its lock is removed
  ([docs/MEMORY.md](docs/MEMORY.md#spill-files)).

### Fixed

Time bounds and time zones. Each of these left rows out, without an error, on a
host or a server outside UTC.

- A change table followed by a MySQL `TIMESTAMP` (`changetable` cdc driver) was
  followed by the server's wall clock. In the hour a change to winter time repeats,
  the later rows sorted behind the committed offset and were never applied, and
  `_cdc_ts` was off by the server's offset from UTC. The session is now UTC.
  Offsets are written with `+00:00`; one written by an earlier version (`Z`) is
  restated from the server's zone on the first start, committed, and resumed from.
- `replay --from <time>` on a target that had an offset resumed from that offset and
  replayed nothing. It now streams from the time, as `--from <offset>` does.
- A MySQL `TIMESTAMP` read by a batch run was the server's wall clock taken as UTC,
  and a filter on it kept the wrong rows. The session is now UTC, as the Postgres
  one is, so `NOW()` and `CURDATE()` in a `mode: "sql"` query are UTC too.
- An ODBC (DB2, Teradata) `DATE` or `TIMESTAMP` was read in the host's zone, and an
  Oracle one in the server machine's, so values moved with the zone, a date by a
  day, and a filter kept the wrong rows. Both are the wall clock the table holds,
  read as UTC, like every other database's.
- PySpark engine: on a host outside UTC, a JDBC timestamp with no zone and the
  filter pushed down on it were hours apart, and a `timestamp` parameter in a
  Postgres `mode: "sql"` query was read in the host's zone: on a host in New York a
  window's first four hours were not read. The driver and executor JVMs now run in
  UTC, and MySQL and MariaDB sessions are set to it (a connection that names a
  zone is left alone). A timestamp parameter keeps its fraction and is written
  with `+00:00`, which MySQL and Oracle accept.
- PySpark engine: a cdc load whose `sequenceColumn` is a timestamp failed after the
  target had committed, because the watermark could not be written, and compared
  sequences by the host's wall clock. It is kept and compared as an instant.

### Documentation

- `docs/CDC.md`: a change table cannot be read over ODBC yet, since the ODBC library
  reports no column types; the page said it only had not been run.

## v1.7.4

### Fixed

- Requires mainframeconv v1.5.1, which (through avroguard v0.2.1) decodes
  Avro with `github.com/xogtatech/avro/v2`, the XogtaTech hamba/avro fork
  with the GO-2026-5046/5047/5048 fixes under its own module path, instead
  of relying on a `replace` that never reached this module (iteration-17 low
  "avro replace blocks `go install @version`"). artio-etl's own build does
  not link the Avro decoder; this keeps its mainframeconv pin current.
- The dropped-column check (L1-1) covers a cdc document. A cdc block cannot
  reveal, so no vault is involved, but `validate` passed a cdc target whose
  merge key, tracked column, operation or sequence column the block reads and
  does not keep, and `serve` refused it only after the catalogs and
  connections had been resolved, a secrets backend among them. `validate`,
  `serve` and `replay` now check the names the merge reads against what the
  block projects before anything is resolved or opened, and refuse with
  `COLUMN_NOT_FOUND` (L1-1).
- One L1-1 refusal everywhere. `validate`, a batch `run` and a cdc `serve`
  give the same message, naming the pointer, the step that names the column,
  the column and the block that reads but does not keep it, never a value; a
  batch run's failure now carries the code `COLUMN_NOT_FOUND` and the pointer
  rather than `SCHEMA_INVALID` around the same text (L1-1).
- A cdc target's `quality` was accepted and never applied. It is now refused
  with `CDC_TARGET`, as a cdc block's own `quality` is.

## v1.7.3

### Security

- A Pushgateway grouping value is one value. The pipeline name went into the
  push path only `url.PathEscape`d, and the Pushgateway reads its path as
  label/value pairs, so a name with `/`, `%` or a dot segment could decode
  into further labels or climb the path. A name that is not plainly one
  segment (letters, digits, `_`, `-`, `.`, and not `.` or `..`) now goes in
  the Pushgateway's base64 form, `pipeline@base64/<URL-safe base64>`, as
  artio-ingest's artio-obs pushes (I-1).

### Fixed

- A revealed column a block reads but does not keep (`"keep": false` while
  another of its columns is kept) passed egress, which follows what the block
  keeps, and the plan, and a join filter naming it then failed the run with
  `COLUMN_NOT_FOUND` after the vault had been asked. The plan now checks the
  names a join's filters and HAVING and a target's quality rules use against
  the schema the run gives that node, and `validate` makes the same plan
  (for a batch document), so `validate` and `run` refuse it before any vault
  is asked, with `COLUMN_NOT_FOUND` naming the column, the block that drops it
  and the pointer (L1-1).
- `validate` called a file delivery's local base that does not exist yet
  permitted without looking at any filesystem, and a base whose filesystem
  could not be read was permitted too. A base that does not exist yet is now
  judged by its nearest existing parent's filesystem, where it would be
  created, so one under a network mount is protected in `validate` as at
  delivery, and the decision says it does not exist yet (delivery opens the
  base as it is and refuses it until it does). A path that cannot be a
  directory (it, or a parent, is a file) or whose filesystem cannot be read is
  protected (L1-2).
- A run parameter whose value would open a quoted string with a quote
  (`name = '${x}'` with a value starting `'`) made `'''`, which the engine's
  compiler reads as a triple-quoted string, and the filter failed to compile.
  `guards.ExpandFilter` now refuses it where the parameter is placed, with
  `INVALID_PARAMETER` naming the parameter and never its value (L1-3).

## v1.7.2

### Security

- A run parameter could widen a predicate in the Go engine. A target's
  `overwriteFilter` doubled a string parameter's quotes but not its
  backslashes, and the engine (like Spark) reads a backslash in a string as an
  escape, so a value ending in `\'` ran on into the predicate; a placeholder
  inside quotes (`business_date = '${business_date}'`) was substituted as
  text, so a value with a quote closed the string; and a block filter
  substituted every placeholder as text. Any of these could turn "replace one
  day" into "replace every row" of the customer's table. Block filters and
  `overwriteFilter` now go through `guards.ExpandFilter`, which reads the text
  with the engine's own tokenizer: outside quotes a parameter is a literal of
  its declared type (an `int`, `bigint`, `decimal` or `boolean` value must be
  one; a parameter with no declared type may only be literals separated by
  commas, so `id IN (${ids})` still takes `1, 2, 3`); inside a quoted string
  its quotes and backslashes are escaped; in a quoted name, a comment, or
  joined to a name it is refused with `INVALID_PARAMETER`, naming the
  parameter and never its value. A source's `snapshotId` (parsed as an
  integer) and a delivery path (checked when the delivery opens) keep plain
  substitution; a JDBC source query is sent as written, with no substitution.

## v1.7.1

### Security

- Egress in reverse (B-02) read a predicate with a regular expression that
  stripped what looked like a string literal: a quote inside a comment
  (`-- '`, `/* ' */`), a double-quoted or backquoted identifier, a raw string
  (`r'\'`) or a nested comment paired with the next real quote, and a
  revealed column after it disappeared from the check while the engine still
  evaluated it, so a protected destination received rows a revealed value
  decided. Egress now reads a predicate as execution does. The Go engine
  compiles it with `predicate.Compile`, the compiler every filter, HAVING and
  quality rule runs through, and counts the columns it evaluates; the PySpark
  engine reads it with a lexer that follows Spark's (`etl_engine.sql_lexer`,
  checked against Spark's own analysis in the tests) and counts every name
  Spark may read as a column. A predicate the engine cannot read, or one that
  reaches a column without naming it (`*`, `IDENTIFIER('...')` on Spark), is
  not guessed at: every revealed column in reach counts, and the refusal says
  why. The PySpark block-filter and generator checks read predicates the
  same way.
- B-02 through a parameter. The Go engine substitutes a block filter's
  `${name}` as text, so a value could name a revealed column the document
  never mentions; a run now answers egress again for the filter it compiles,
  before the vault is asked. The PySpark engine rendered a string parameter
  with its quotes doubled, but Spark reads a backslash as an escape, so a
  value with a backslash before a quote closed nothing and ran on into the
  predicate; a predicate's string parameter is now written with every
  backslash, quote and line break escaped, and a placeholder Spark reads
  inside a string, quoted identifier or comment is refused. A JDBC source
  query keeps its database's quoting.
- `--metrics-push` (`internal/observe`) used Go's default client with no
  checks. It now follows artio-ingest's Pushgateway rules: the address must
  be http or https with a host; user info in it is refused; plain http to a
  host other than this one is allowed, warned once and recorded in the
  result as `metricsPush` (origin and transport); a redirect is followed only
  to the same scheme, host and port; the push goes through the estate's proxy
  rule (`internal/proxyenv`) and times out after 30 seconds; and an error, or
  the `metrics` command's confirmation, names the gateway's origin only, never
  its path, query or user info.
- The PySpark lineage emitters' delivery errors named the collector's whole
  address, path, query and user info included; they name its origin only.

### Other

- `ci.yml` said `ci-required` was the one status check branch protection
  requires; protection on main requires it and the six security-scan checks.

## v1.7.0

### Security

- JDBC table reads (Go engine): the table a document names went into the
  FROM clause after a check that only refused quotes, spaces, semicolons and
  parentheses, so `customers,secrets` joined in a second table,
  `customers/**/JOIN/**/secrets/**/ON/**/1=1` did the same, and a trailing
  `/*` commented away the pushed WHERE and the LIMIT. A table is now `table`,
  `schema.table` or `catalog.schema.table`, each part a plain identifier (a
  letter or underscore, then letters, digits, underscores or dollar signs),
  written bare so the database folds its case as before, or quoted the
  dialect's way (`"..."`; backticks on MySQL, Databricks and ClickHouse;
  `[...]` or `"..."` on SQL Server) and re-quoted on output with an embedded
  closing quote doubled. Anything else is refused with `UNSUPPORTED_SOURCE`.
  A column a table read selects is held to the plain-identifier grammar too:
  a comment or comma in a column name put a FROM of its own into the SELECT
  list. The PySpark engine applies the same grammar to a jdbc source's
  `table` before it becomes Spark's `dbtable`, refusing anything else with
  `UNSUPPORTED_SOURCE_COMBINATION`.
- Databricks CDC: a column name the catalog returned was backtick-quoted
  without doubling a backtick inside it, so a column named by whoever can
  alter the source table could close the identifier and add its own
  expression, such as a subquery on another table, to the SELECT the
  connector sends. Identifiers are now quoted with the backtick doubled. The
  PySpark engine's Spark SQL identifiers (Hive partition names read from
  the metastore, quality-rule columns, fixture and file-source columns,
  table and SCD2 identifiers) double it too.
- `repeat`, `space`, `array_repeat`, `lpad` and `rpad` take their count or
  width from the data as easily as from the document, and allocated whatever
  one row asked for: `array_repeat` with a million was 126 MiB for one cell.
  Every value one call produces for one row is now held to a ceiling,
  16 MiB by default, checked before the allocation; going over stops the run
  with `VALUE_TOO_LARGE`, naming the function, the size and the ceiling.
  `artio-etl run --max-value-size` sets another ceiling
  (`docs/SPARK-DIFFERENCES.md`).

### Other

- Proxies: an always-direct destination written in a form the URL parser
  does not read as an address was proxied. `2852039166`, `0xa9fea9fe`,
  `0251.0376.0251.0376` and `169.254.43518` (inet_aton's forms of
  169.254.169.254) and `64:ff9b::a9fe:a9fe` (its NAT64 form) are an address
  to a resolver that reads the host as inet_aton does, so a vault or
  metadata request in those forms could go through the proxy. Go
  `internal/proxyenv`, the local API's `egressproxy.py` and the reveal jar's
  `ProxyEnv` now read a host of one to four numeric parts as inet_aton does
  and an address in `64:ff9b::/96` as the IPv4 address it embeds, for
  always-direct, and pass artio-ingest's 24 new conformance cases
  (`testdata/proxy-conformance.json`, 153 cases).
### Security

- Egress (pentest B-02): the rule followed the columns a destination
  receives, not what decided its rows, so a protected destination could
  learn a clear value from which rows arrived, how many or in what order: a
  filter or `having` on a revealed column, a semi or anti join keyed on one,
  a rank ordered by one, a count of groups keyed on one. On both engines,
  `validate` and `run` now refuse a protected destination, before the vault
  is asked, when a revealed column (an alias or a column computed from one
  included) is upstream of it in a filter, `having`, join key, `groupBy`,
  `distinct` aggregate, window `partitionBy` or `orderBy`, generator, quality
  rule that is not `warn`, or a `rowCount` guard on a node one of those
  decided. The refusal (`EGRESS_REFUSED`) names the column, the position and
  its pointer; `validate` lists the uses under `decidedBy`. A permitted
  destination is unaffected (docs/REVEAL.md, Revealed columns that decide
  rows).

### Changed

- Dependencies at their releases, with no pseudo-versions: artio-secrets
  v1.6.0 (the estate's proxy rule, strict endpoints), the iceberg-go fork
  `third_party/iceberg-go/v0.8.0-artio.3` (was a pseudo-version after
  v0.8.0-artio.2 for `rest.SetProxy` and the `/v1/config` refusals),
  gomainframe v1.5.0 and mainframeconv v1.5.0 (checked layout sizes, ODO
  counts fitted to the record, D-03), thriftsasl v1.1.0 (a premature SASL
  `COMPLETE` refused, D-01).
- Reveal jar proxies: an explicit `-Dhttps.proxyHost` or `-Dhttp.proxyHost`
  given to the JVM now wins over `HTTPS_PROXY`/`HTTP_PROXY`/`NO_PROXY` (and
  `spark.artio.reveal.httpsProxy`/`.noProxy`), as it does in artio-dr and
  Orchestra's runners (artio-ingest `docs/PROXY.md`, "Explicit JVM
  properties"); the variable used to win and the `-D` value was only warned
  about. The vault requests then go as the JVM's own selector decides (its
  `-D` proxy and `http.nonProxyHosts`), loopback, link-local and metadata
  addresses and the in-cluster Kubernetes API stay direct, and each `-D`
  value that disagrees with a variable is warned once per JVM. Tests: an
  explicit `-Dhttps.proxyHost` carries the vault's CONNECT while the
  `HTTPS_PROXY` proxy is never asked, the always-direct destinations stay
  direct under it, and `-Dhttp.proxyHost` alone counts as explicit.

- Database deliveries: the transport was invisible. Postgres defaulted to
  `sslmode=disable`, sqlserver, oracle and clickhouse took any of their
  drivers' aliases (`encrypt=mandatory`, `SSL=enable`, `secure=1`) without a
  word, and a mysql `tls=` never reached the driver, so revealed values
  could be delivered in plaintext or over an unverified certificate with
  nothing in the run's evidence. Each dialect's TLS setting is now read
  strictly (an unknown, malformed, wrongly cased or repeated value is
  `DELIVERY_REFUSED` before anything is opened, naming the setting, never
  its value); postgres unset is the driver's `prefer`, stated explicitly,
  and `properties.sslmode` is honoured; mysql `tls`/`ssl-mode` reach the
  driver and any other mysql URL parameter, which the driver never saw, is
  refused. Each database delivery records `transport` (`tls-verified`,
  `tls-unverified` or `plaintext`, for postgres `prefer` as the server
  agreed it) and `transportSetting`, and a run that reveals columns and
  delivers them over anything but verified TLS warns on stderr. The
  customer's choice is not refused (ADR 0004). Kafka deliveries also record
  `transportSetting`.
- REST catalogs: the catalog server's `/v1/config` could move
  `oauth2-server-uri` to a host of its choosing, which then received the
  entry's credential, or set `rest.tls.skip-verify` true without it ever
  being recorded. The iceberg-go fork, re-pinned here, refuses both, and a
  `uri` moved to another scheme or host, when the catalog is opened;
  `rest.tls.skip-verify` comes only from the catalogs file, where it is
  recorded and warned as before. A REST catalog whose `uri` or token
  endpoint is plain `http://` while the entry carries a `credential`,
  `token` or `header.Authorization` is refused with `UNSUPPORTED_CATALOG`
  before anything is sent; a literal loopback address is accepted with
  `ARTIO_ALLOW_LOOPBACK_HTTP=1`. The catalog client's own transports
  follow the process's proxy rule (`internal/proxyenv`, through the fork's
  `rest.SetProxy`) instead of `http.ProxyFromEnvironment`.

### Other

- UI test dependency: jsdom 25 to 31.3, which takes parse5 from 7.3.0
  (GHSA-wp8c-jm64-5g84) to 8.1.1. Test-only; nothing shipped changes. jsdom
  31 needs Node 22.22.2 or later (CI's Node 22 line).
- Proxies: one rule, tested. The engine's three copies of the outbound
  proxy rule (Go `internal/proxyenv`, the local API's Git publishing in
  `services/api`, the reveal jar's `ProxyEnv`) had drifted from each other
  and from the rest of the estate. Each now passes every case of
  artio-ingest's `docs/proxy-conformance.json` (the rule is its
  `docs/PROXY.md`), read from this repository's copy,
  `testdata/proxy-conformance.json`, which `ci/check.sh` compares with
  artio-ingest's `main` (`ARTIO_INGEST_PROXY_VECTORS_REF` names another ref;
  an unreachable upstream fails the check). What changed:
  - All three now: both spellings of a variable set to different values is
    refused, naming it (an empty upper-case one falls back to the lower case);
    a malformed `NO_PROXY` entry is refused naming the variable and the
    entry's position, even with no proxy set (it was skipped, or read
    loosely); `.name` and `*.name` match subdomains only and a name never
    matches an IP-literal destination; `name:port` and `IP:port` entries
    match only that port; always direct now also covers `kubernetes.default`,
    `kubernetes.default.svc` and the names under it, a
    `KUBERNETES_SERVICE_HOST` address in any spelling and IPv4-mapped
    loopback and link-local addresses.
  - Go: the run's `proxy` record is `scheme://host:port` with credentials as
    `REDACTED`, and covers `HTTP_PROXY` too (`https:<a> http:<b>` when the
    two differ); it was the HTTPS proxy's `host:port`. The warning shows
    credentials as `REDACTED`. `0.0.0.0` is no longer always direct.
  - Local API (`services/api/egressproxy.py`, a copy of artio-ingest-api's):
    `HTTP_PROXY` is read and checked, and a scheme other than `http` in either
    variable is refused (422); `NO_PROXY` ports and CIDR ranges are honoured
    (urllib's reading dropped the port, so `host:8443` exempted every port).
  - Reveal jar: the rule is applied by the client's own `ProxySelector`
    instead of the JVM's `https.proxyHost`/`http.nonProxyHosts`, which cannot
    express it (`.example.com` matched `example.com` itself, ports were
    dropped, CIDR ranges off an octet boundary were proxied), and the JVM's
    system properties are no longer changed. `HTTP_PROXY` is read and an
    `https://` or `socks5://` proxy in it is refused. A `-Dhttps.proxyHost`
    is used only when the variables name no proxy; one that disagrees is
    warned.
- The README says what `ci/check.sh` needs from the network: the Go module
  proxy (or a warm cache with `GOPROXY=off`) and raw.githubusercontent.com
  for the config-keys comparison.

### Security

- File delivery to a local directory (pentest 2026-12-21, B-01 and E-7):
  the local-directory egress default was a check of the path's spelling, and
  a delivery's path a lexical check. A base, or a directory under it, that
  was a symbolic link or a mount of a network or FUSE filesystem (NFS,
  SMB/CIFS, 9p, an S3 FUSE mount) received revealed values with no
  `"egress": "permitted"`. Now the base is inspected in `validate` and `run`,
  and at delivery the directory a file is written in is opened once beneath
  the base (`os.Root`: `openat` with `O_NOFOLLOW` per element) and its
  filesystem read from the open descriptor (`fstatfs`), again immediately
  before the rename or link that makes the file visible. Only filesystems
  known to be local disks count (Linux, macOS and Windows lists in
  `docs/DELIVER.md`); a revealing delivery anywhere else is refused with
  `DELIVERY_REFUSED`, naming the filesystem, unless the entry states
  `permitted`. A directory on `deliver.path` that is a symbolic link, inside
  the base or out, refuses the delivery before anything is written, and a
  directory swapped for a link mid-run cannot redirect the write.
- File delivery reconcile (E-7): a commit whose answer was lost was settled
  by file names, so a link made before its answer was lost was reported as
  not committed (retryable: delivered twice) and a final name holding
  another file as committed. A file delivery now records `sha256` with
  `bytes` in its result (the commit record), and reconcile compares the
  destination's content with it: the final name holding the run's bytes is
  committed, the staging name holding them is removed and not committed,
  anything else is `commit_unknown`.

## v1.6.0

### Security

- PySpark engine: its connections file was read loosely, so a misspelled
  key such as `egres`, or a kafka `tsl`, was dropped and the entry read as
  if it said nothing. It is now read with the same closed lists as the Go
  engine and Artio Run (`testdata/config/config-keys.json`, which a test
  compares the engine's tables with): one top-level key, `connections`; the
  entry keys; `egress` `protected` or `permitted`; the kafka, file and sftp
  property lists; string values only. Anything else is refused before a
  session is built, in `run` and `lineage`, with `MALFORMED_CONNECTIONS`,
  naming the file, the entry and the key. The engine does not resolve
  secret references, so `urlRef` and `propertiesRef` are refused there
  rather than ignored; `basePath` is a file source's base, as on the Go
  engine. A bare mapping of entries without `connections` is no longer
  accepted. A refused catalogs file is named in the message too.
- Egress: a network share was taken for a local directory, so a file
  delivery to `\\server\share` (on Windows) or `//server/share` (on any OS)
  was permitted to receive revealed values by default. A base that starts
  with two slashes or backslashes, either way round (`\\server\share`,
  `//server/share`, `\\?\UNC\...`, `\\.\UNC\...`, and a
  `file:////server/share` url), is never a local directory, on any OS, and is
  protected unless its entry says `"egress": "permitted"`. The PySpark
  engine and the Scala reveal jar have no local-directory default: every
  PySpark target is a lake table held to its catalog's entry.
- Proxies: every HTTP client honours `HTTPS_PROXY`/`NO_PROXY`, with TLS end
  to end and verified against the destination. Go (`internal/proxyenv`): one
  Proxy function for the vault client and `http.DefaultTransport` (the
  catalogs, the Pushgateway, the warehouses' HTTP drivers), which always
  reaches loopback, link-local and metadata addresses and the in-cluster
  Kubernetes API directly; a malformed proxy value is refused at startup
  (`INVALID_PROXY`, naming the variable, never the value); a proxy in use is
  warned once on stderr, credentials redacted, and recorded in the run's
  result and detail file (`proxy`: `host:port` or `null`). The local API's
  Git publishing went to GitHub and Bitbucket directly on purpose; it now goes
  through `HTTPS_PROXY`'s `CONNECT` tunnel (unless `NO_PROXY` names the host),
  as artio-ingest-api's does, refusing a malformed value (422) and warning
  once. The reveal jar read only the JVM's proxy properties; it now maps
  `HTTPS_PROXY`/`NO_PROXY` onto `https.proxyHost`, `https.proxyPort` and
  `http.nonProxyHosts`, read on the driver and applied on every executor,
  unless the JVM was given its own (explicit `-D` wins, a disagreement is
  warned).
- MySQL cdc: an unknown `tls` (`ssl-mode`) value was taken for skip-verify
  on the replication connection, under a suppression whose reason said the
  operator had asked for it. The accepted values are now listed (no TLS:
  absent, `false`, `disable`, `disabled`; verified: `true`, `required`,
  `verify_ca`, `verify_identity`; not verified: `skip-verify`, `preferred`)
  and anything else is refused (`CDC_OPTION_INVALID`), naming it. An explicit
  `skip-verify` or `preferred` stays allowed, the server being the
  customer's; it is recorded in the block's report (`transport`: `tls`
  `unverified`) and warned when the block starts.
- The connections file and the catalogs file are read strictly, with the key
  schema artio-ingest publishes (docs/CONFIG-FILES.md there;
  `testdata/config/config-keys.json` here, checked against artio-ingest's by
  `ci/check.sh`): an unknown key, a closed driver property list (kafka, file,
  sftp) broken, or an `egress` or `access` outside its values is refused,
  naming the entry and the key. A kafka cdc source now reads the SASL user
  from `username`, like a kafka delivery (`user` only from an entry with no
  driver).
- An Iceberg REST catalog's `rest.tls.skip-verify` is `true` or `false`, any
  case, in `properties` only (in `propertiesRef` it is refused: a setting,
  not a secret); anything else is refused (`UNSUPPORTED_CATALOG`) before anything is
  read, where iceberg-go read every value but `true` as verify. `true` is
  allowed, the catalog being the customer's, recorded in the run's result
  (`transport`) and in `serve`'s report (`catalogs`), and warned.
- The reveal client's link to Artio Custody and Artio Keyring is https only,
  on both engines. Plain http is accepted only to a loopback address
  (`localhost`, 127.0.0.0/8, `::1`, named literally) with
  `ARTIO_ALLOW_LOOPBACK_HTTP=1`, which prints a warning.
  `ARTIO_REVEAL_ALLOW_PLAINTEXT`, which allowed http to any host, is removed,
  and so is the silent acceptance of http to loopback without the flag. The
  Spark conf key is `spark.artio.reveal.allowLoopbackHttp`.
- PySpark engine: its catalogs file is read strictly. An entry takes
  `kind`, `uri`, `warehouse`, `token`, `credential`, `egress` and `options`;
  any other key is refused before a session is built, naming the entry and
  the key. Other Spark settings go under `options`, which pass through,
  except a TLS skip option (a key with `skip-verify`, `skip_verify` or
  `insecure`): `true` or `false` only, `true` warned and recorded in the run
  manifest's new optional `catalogTls`. A catalogs file that is not an object
  of catalogs is an error, never no catalogs. `egress` is no longer passed to
  Spark as a catalog setting either way.

- Egress of revealed values. artio-etl read a connection's `egress` and did
  not act on it, so `artio-etl validate` and `run` used directly with a
  document that reveals (contract 1.12) and delivers (1.13) or writes a lake
  table were never held to the rule Artio Run applies to a reverse contract.
  They now are, on both engines. A target may receive a revealed column, or
  any column computed from one (followed through transforms, generators,
  joins, USING keys, aliases, grouping keys and aggregates, erring towards
  revealed), only when the environment states its destination is on
  premises: a delivery whose connections entry says `"egress": "permitted"`,
  a `file` delivery whose base is an absolute local path and whose entry does
  not say `protected`, or a lake table (and a quality gate's dead letter)
  whose catalogs entry says `"egress": "permitted"` (a new catalogs-file
  field on both engines). Everything else is protected: database, Kafka and
  SFTP connections, object stores and any url scheme, relative paths, entries
  missing from their file, unstated catalogs and tables landed under
  `--warehouse`. A revealed column bound for a protected destination is
  refused with `EGRESS_REFUSED`, naming the destination, why and every
  revealed column, at `validate` (which now takes `--connections-file` and
  `--catalogs-file` and prints each destination's policy) and at `run`,
  before a reference is resolved, the vault is asked or a source is opened.
  `--egress protected` or `ARTIO_EGRESS=protected` tightens every
  destination; nothing loosens one. An egress that is neither protected nor
  permitted is `EGRESS_INVALID`. A url given only by `urlRef` is never read
  as a local base. The rule's cases are `testdata/egress/conformance.json`,
  run by both engines and by Artio Run. The Kafka transport is unchanged:
  recorded and warned about, refused only when `tls` is malformed. Spark SQL
  calling `artio_detokenize` or `artio_decrypt` in a user's own session is
  outside Artio's boundary and is documented as such
  (docs/REVEAL.md#egress, docs/DELIVER.md#egress, ADR 0004).

### `slice` takes INT arguments, as Spark does

- Go engine: `slice(x, start, length)` read start and length as 64-bit
  integers, so a huge length could overflow `start - 1 + length` and answer
  an empty array. Both are now Spark INTs: a value outside the INT range is
  a `CAST_OVERFLOW` error, a negative length is
  `INVALID_PARAMETER_VALUE.LENGTH`, and a start of 0 is
  `INVALID_PARAMETER_VALUE.START`, as in Spark. A negative start before the
  first element answers an empty array (it was clamped to the first
  element), and a null start or length answers null. The column kernel
  agrees with the per-row function.
- PySpark engine: a literal `slice` start or length outside the INT range is
  refused (`TRANSFORM_ARGUMENT_VALUE`) before Spark runs. Spark 4 raises on
  it already; Spark 3.5 without ANSI mode cast it silently (2^32 + 2 read
  as 2).

### Live-suite dispatch takes a database from a list

- A manual run of `.github/workflows/live.yml` picks `database` from a fixed
  list (`all`, the eight database jobs, `pyspark`) instead of free text, and
  the workflows pass matrix values to their shell steps through `env` rather
  than splicing `${{ }}` into the script, so no dispatch input can reach a
  shell as code.

### PySpark image runs as a non-root user

- `pyspark/setup/Dockerfile` runs the API and the engine as uid 10001
  (`artio`), not root. The interpreter, virtualenv and source stay root-owned
  and read-only to it; it writes only its home (the Ivy cache, which the build
  now resolves as that user so a start still needs no Maven Central) and the
  working directory (pipelines saved into `examples/`, a local Hive run's
  metastore). The image has a `HEALTHCHECK` that probes `/health` when the
  container serves the API.
- `pyspark/setup/docker-compose.yml` publishes the API on `127.0.0.1:8000`
  only. The control plane authenticates nobody; to reach it from elsewhere,
  put an authenticating proxy on the host in front of it (see
  `services/api/README.md`).
- The image's `api` role starts the maintained control plane
  (`services/api/control_plane.py`); it named a module that no longer exists
  and could not start. `control_plane.py` takes `--host` (default
  `127.0.0.1`); the container passes `0.0.0.0` inside its own network
  namespace, and only loopback `Host` headers are answered either way.

### Governance evidence without an external package

- The `governance` extra (`xogtatech-governance-bindings`) is removed. No
  index publishes that name, so installing the extra could fetch anybody's
  package of that name. The evidence file (`--artio-orchestra-context`,
  `--governance-evidence`) is now always written with types defined in this
  repository (`etl_engine/governance_contract.py`): the context Artio
  Orchestra's agent writes and the 1.x bundle its importer reads. Evidence no
  longer needs anything installed, and its tests run instead of skipping.

### Dependencies: the SP1 library tags

- artio-secrets v1.5.0 (was v1.2.0), gomainframe v1.4.1 (was v1.3.0),
  mainframeconv v1.4.0 (was v1.1.1), thriftsasl v1.0.2 (was v1.0.1).
  With artio-secrets v1.5.0 the Vault is an own link: a `VAULT_ADDR` of
  `http://` to anything but a loopback address, and `VAULT_SKIP_VERIFY=true`,
  are refused when a `urlRef` or `propertiesRef` resolves, before any
  connection is made and before the token is sent (`CONNECTION_SECRET`,
  naming the variable). gomainframe v1.4.1 reads a DB2 VARGRAPHIC's length in
  characters.

### Source warnings in the run result

- A run's result and detail file carry `warnings`: per block, each reader
  setting the embedded mainframeconv allows but reports through its
  `Config.Warnings()` (today an `s3_endpoint` over plain http). Each is also
  said on stderr (`warning: block <name>: ...`). The key is absent when there
  is none. This engine reads EBCDIC files from a local or mounted path, and
  its reader option list does not include `s3_endpoint`, so the list stays
  empty for every document it accepts today; the evidence path is in place
  for any setting mainframeconv warns about.

### CI: the Kerberos job keeps its Maven repository between runs

- `kerberos-cdp` runs artio-ingest's `tests/kerberos-cdp` at
  `aae5e979` (was `e0475f2b`), whose cluster image build keeps Maven's local
  repository in the BuildKit cache `artio-m2` and, with `CDP_M2_DIR`, loads
  it from and saves it to a directory (`ci/m2-cache.sh`). The job keeps that
  directory with actions/cache per Hadoop version, keyed on the cluster
  POMs, so a run no longer fetches everything from Maven Central and meets
  its 429s. The new pin also brings that harness up to artio-ingest's main:
  resolver retries that honour Retry-After, the build log shown on failure,
  and the patched test-cluster libraries. The pin is now `141f2b00`
  (artio-ingest main with its SP1 library tags); the harness itself is
  unchanged, and artio-load and artio-extract are built from that commit.

### Fixed

- `ci/check.sh` took Spark for ready when `pyspark/.venv` had no PySpark: run
  from the repository root, the engine's own `pyspark/` directory imported as
  a namespace package. The probe now asks for `pyspark.__version__`, which
  only the real package has, so such a venv says SKIPPED instead of failing
  later in the reveal jar build.
- A filter `CAST(... AS DECIMAL(p,s))` whose precision or scale does not fit
  in 32 bits, or whose scale is negative, is refused as `UNSUPPORTED_FILTER`.
  `DECIMAL(4294967306,0)` used to wrap to `DECIMAL(10,0)` and run.
- The same range check now covers every other place a DECIMAL's precision and
  scale come from pipeline text in the Go engine: `cast` / `try_cast`,
  `decimal(x, p, s)` and the `from_csv` schema string. Each
  refuses precision outside 1..38, a negative scale or a scale above the
  precision with `INVALID_TYPE` naming the bad parameter.
  `DECIMAL(4294967306,2)` was read as `DECIMAL(10,2)`, and
  `DECIMAL(10,4294967295)` wrapped to a scale of -1 and crashed the run with a
  panic.
- The PySpark engine checks the parameters of a file source column type and of
  a `cast` / `try_cast` target before Spark sees them: DECIMAL precision 1..38
  and scale 0..precision, CHAR/VARCHAR one length that fits an INT, and no
  parameters on any other type. The error names the contract field.
- Integer arguments that Spark types as INT are range-checked before they are
  narrowed. A scale outside the INT range for `round`, `bround`, `floor`,
  `ceil` and `format_number` is now refused as `DATATYPE_MISMATCH`. Before, it
  wrapped: `round(123.45, 4294967297)` rounded to one place. `bit_get` /
  `getbit` refuse a position outside 0..63 (`INVALID_PARAMETER_VALUE`), where
  they used to answer 0. A rounding scale near the INT limit no longer hangs
  computing a huge power of ten.
- `unix_date` and `hash` of a date are right for every date from 0001 to 9999.
  They used to measure days through `time.Duration`, which saturates about 292
  years from 1970: `unix_date(DATE'9999-12-31')` was 106751 and not 2932896.
- The engine's own counters and positions are checked where they are narrowed:
  - a join side of more than 2^31-1 rows fails with `JOIN_FAILED`;
  - a list or map column past 2^31-1 child values stops with a named limit,
    where the offsets used to wrap;
  - an Iceberg fast-scan batch above 2^31-1 rows is refused;
  - a streaming aggregation refuses more workers than its 16-bit shard numbers
    can address.
- A group-by over two or more integer keys kept apart groups whose key spanned
  the whole int64 range. Before, the composite key's span wrapped, so
  `MaxInt64` coded as the null key and the groups merged.
- Columns and positions a reader takes from a source are checked where they
  used to wrap:
  - an Iceberg or Parquet decimal with a negative scale, or a scale above its
    precision, is refused with `READ_FAILED` and no longer panics;
  - an EBCDIC fixed decimal wider than its declared precision is read in full,
    not cut to its low 64 bits;
  - a MySQL table-map primary-key index out of range is skipped and no longer
    panics;
  - a Postgres LSN sequence or distance stops at MaxInt64 instead of turning
    negative;
  - an Oracle SCN offset past 2^63-1 is refused;
  - a MongoDB start position outside the 32-bit cluster-time range is refused
    as a bad offset.
- Static-analysis findings that are not defects (gosec, Semgrep, Bandit,
  Checkov, hadolint, ShellCheck, gitleaks) carry an inline suppression
  stating why, one per finding; ShellCheck warnings in the scripts are fixed
  rather than suppressed where the fix was the script's intent.

## v1.5.1

### Deliveries: a lost commit answer, and Kafka transport

Artio enforces rules within its own boundary and leaves upstream and
downstream policy to the system's owner, making the choice visible rather
than forbidden ([ADR 0004](docs/adr/0004-deliveries-enforce-within-artios-boundary.md)).

- A delivery commit whose answer was lost is no longer recorded as
  `aborted` and retried. Every delivery has a `deliveryId`
  (`<pipeline>/<run id>/<target index>`). A file delivery reconciles the
  rename from its staging name and reports `committed` or `aborted` with
  `reconciled: true`. A database or Kafka delivery cannot be reconciled
  without objects in the customer's system, which Artio does not create: it
  is `commit_unknown`, failure `DELIVERY_COMMIT_UNKNOWN`, not retryable, and
  the message names the delivery id to check. A database commit the server
  itself refused is still `aborted` and retryable.
- A run whose commit fails after an earlier delivery committed is not
  retryable, unless each committed delivery is a file that replaces: a retry
  would append those rows again.
- Kafka `tls` is a strict boolean (`true`, `false`, `1`, `0`, any case;
  absent is false). Any other value, and a `tls_ca` without `tls` true, is a
  configuration error instead of a silent plaintext connection. TLS always
  verifies the brokers.
- A broker's own setup is not refused: a delivery over plaintext, with
  `PLAIN` or carrying revealed columns, is made. Each kafka delivery records
  `transport` (`tls` or `plaintext`) and `carriesRevealed`, and revealed
  columns over plaintext print a warning.

## v1.5.0

### Reveal at scale

- A revealing run reads ahead and reveals several batches at once
  (`max(2, ARTIO_REVEAL_CONCURRENCY)`), each batch's revealed columns in
  parallel, and hands them on in the order read. On the rehearsal estate
  (10M rows, card numbers through Artio Custody and a sealed column through
  Artio Keyring, eight requests in flight) this took the run from 194k to
  273k rows/s; before it, a batch's columns were revealed one after the other
  and nothing was in flight while the source decoded or the target wrote.
- `ARTIO_REVEAL_CONCURRENCY` defaults to 8, not 2. Two in flight revealed
  151k rows/s on the same estate; past eight the rate stayed flat and only the
  vaults' answer times grew.
- The result carries `reveal`, one entry per revealed column: `cells`
  revealed, values `sent` after deduplication and the `requests` that carried
  them. They match the vault's audit lines for the run (`query_id` = `runId`).
- An Iceberg catalog entry may be `sql`: the installed estate's SQLite catalog
  that artio-load commits to (artio-ingest `release/estate`), read with a pure
  Go driver. A SQL catalog keeps tables under the catalog's name, so the entry
  is named as the writer named it (`artio-load`).
- A reveal stream whose consumer stops early no longer reads another batch
  from the source after the consumer has left.

### Cloudera Base on premises 7.3.1 SP3 is the on-premises floor

- The floor is Cloudera Base on premises 7.3.1 SP3 (7.3.1.500 or later),
  tested up to 7.3.5.0. CDP 7.1.9 and 7.3.1 before SP3 are not supported
  (Impala 4.0, Spark 3.4 or older); the path is an upgrade to 7.3.1 SP3.
  README "Supported platforms" in both engines has the component table and
  the known limits.
- The Go engine keeps its writer defaults: Iceberg tables it creates are
  format version 2 with zstd data files, plain Parquet targets Snappy, both on
  arrow-go's footer. The Snappy / footer 1.0 / v1 page settings briefly made
  for Impala 4.0 and Hive on Apache Hadoop 3.1, and the tests that pinned
  them, are gone.
- `tests/cdp-compat`, run in CI: Spark 3.5.4 with Iceberg 1.5.2 writes a
  format v2 source table through a Hive Metastore (day and bucket partitions,
  then a merge-on-read update leaving a position delete); artio-etl reads it
  and writes an append and an SCD2 history; Spark answers `read.sql`, Hive
  3.1.3 with Iceberg 1.5.2's handler reads every row back, and Impala 4.4.1
  answers `read.sql` through the Iceberg tables. A second cell runs 7.3.5's
  Spark 3.5.8 with Iceberg 1.10.1 and Impala 4.5.0.
- The PySpark engine's floor is Spark 3.5.4 (`pyspark>=3.5.4,<4.3`); the
  `pyspark-floor` CI job runs it with Iceberg 1.5.2, and Spark 3.5.8 with
  Iceberg 1.10.1, on Python 3.11 and JDK 17. `etl_engine/compat.py` supplies
  the three PySpark 4.0 calls the engine makes (`timestamp_add`,
  `timestamp_diff`, `Column.try_cast`). A retried SCD2 merge restages against
  the table as it then stands, and the session sets
  `spark.sql.legacy.createHiveTableByDefault=false`, as Spark 4 does by
  default.

### Kerberos on a Cloudera cluster

- A `hive` catalog reaches a kerberised Hive Metastore and HDFS. Its
  `properties` name the client configuration directory
  (`hadoop.conf-dir`: `core-site.xml`, `hdfs-site.xml`, `hive-site.xml`) and
  the login (`kerberos.principal`, `kerberos.keytab`, `kerberos.krb5-conf`);
  the metastore is reached over SASL up to `privacy`, HDFS with Kerberos at
  `privacy`, through an HA nameservice and into encryption zones. This comes
  from the iceberg-go fork, now pinned at the artio-ingest commit that adds
  it; README "Supported platforms" shows a catalogs-file entry.
- `tests/kerberos-cdp/etl.sh`, run in CI by the new `kerberos-cdp` job: it
  checks artio-ingest out at a pinned commit and runs its
  `tests/kerberos-cdp/run.sh` (KDC, KMS and HA HDFS on Hadoop 3.1.4 and, in
  a second job, 3.4.2; Hive 3.1.3's metastore; Java 17; `privacy`; the
  warehouse an encryption zone)
  with this step: artio-etl reads the table artio-load committed and writes
  `cdp.etl_accounts`, Spark 3.5.4 with Iceberg 1.5.2 reads it back value by
  value, its files are checked to be encrypted on disk, and a wrong keytab is
  refused with a message that says so.

### Removed

- `cmd/artio-etl/legacyenv.go`, which copied pre-rename `SNOOK_*` and
  `SNOOKETL_*` variables: Artio has no installed base to carry forward.

### Added

- Authorised reads: contract 1.12 `reveal` on a column. `vault-token` is
  revealed through Artio Custody's `/v1/reveal/detokenize`, and `encrypt` is
  opened through Artio Keyring's `/v1/reveal/decrypt`. Both happen where the
  block is read, so filters, transforms and joins see clear values. The
  document names no endpoint or credential. The engines read
  `ARTIO_VAULT_URI`, `ARTIO_KEYRING_URI` and a workload identity token from
  `ARTIO_REVEAL_TOKEN_FILE`, re-read on every request. Requests are batched
  (`ARTIO_REVEAL_BATCH`, default 4,096) and deduplicated; the Go engine bounds
  them with `ARTIO_REVEAL_CONCURRENCY` (default 2). Null and empty values are never
  sent. Reveal fails closed: both engines end the run with `REVEAL_REFUSED`
  (401, 403, 410 or 422) or `REVEAL_FAILED`, and neither passes a token
  through or substitutes a null. Some documents are refused at validation:
  - `pseudonymize` and `mask`, which are irreversible;
  - `fpe`, which is not served yet;
  - a revealed column that is not a string;
  - a block filter that names a revealed column.

  The Go planner never pushes a predicate on a revealed column into the
  source read. See [docs/REVEAL.md](docs/REVEAL.md).
- The Artio reveal jar (`jvm/reveal`, `artio-reveal-spark_<scala>.jar`)
  provides the Spark SQL functions `artio_detokenize(token, purpose, column)`
  and `artio_decrypt(value, subject, purpose, column, class)`. They are JVM
  functions. An extension (`com.xogtatech.artio.reveal.RevealExtensions`)
  lifts them out of a projection at analysis, and an operator reveals each
  partition's values in batches through the jar's HTTP client. No Python
  worker is involved.
  - The PySpark engine's `reveal` step builds its columns with these
    functions and loads the jar and the extension into its sessions.
    `etl_engine.reveal.spark.register(spark)` adds them to a session that is
    already running.
  - `jvm/reveal/build.sh` compiles the jar with the Spark distribution's own
    Scala compiler: Scala 2.12 for Spark 3.5, Scala 2.13 for Spark 4.
- The transform registry refuses every `artio_` function
  (network/credential-bearing).
- CI:
  - `ci/check.sh` builds the reveal jar before the PySpark tests, and
    `pyspark-floor` builds it for its Spark.
  - The new `reveal-floor` job covers the Cloudera Base 7.3.1 SP3 floor:
    Spark 3.5.4 with Python 3.11 and Java 17, and Spark 3.5.8. It builds the
    Scala 2.12 jar against Spark 3.5.4 and runs it on both, against a fake
    vault and then end to end against Artio Custody and Artio Keyring built
    from source (`ci/reveal-e2e.sh`).
- Deliveries: contract 1.13 `deliver` on a target sends a block's rows to an
  existing database table (Postgres through pgx CopyFrom, SQL Server bulk
  copy, Oracle array-bound INSERT, DB2 multi-row INSERT with
  `-tags odbcsql`), to a CSV, fixed-width or Parquet file on a local
  directory or an SFTP server, or to a Kafka topic (franz-go, one JSON message
  per row). See [docs/DELIVER.md](docs/DELIVER.md).
  - Every delivery is staged, then committed after every target and quality
    gate has succeeded: one database transaction; a
    `.<name>.artio-partial-<run id>` file renamed at the commit (`create`
    never replaces an existing file); one Kafka transaction under the
    transactional id `artio-etl/<pipeline>/<topic>`. Any failure, a vault
    refusing a reveal part-way through the stream included, rolls back,
    removes the partial or aborts. `--dry-run` opens no destination.
  - Refused before anything is read: a missing table, topic or column, a file
    that exists in `create` mode, a fixed-width file without a width for
    every column, a path that is absolute or has a `..` element, and a host
    key that is not in the connection's `known_hosts` (required for SFTP). A
    value wider than its fixed width fails the run (`DELIVERY_REFUSED`) and is
    never truncated.
  - The run result lists `deliveries` with their status; the run manifest
    reports each as a target `deliver:<connection>/<destination>`.
  - Connections take an optional `egress` (`permitted` or `protected`), which
    artio-etl keeps and does not act on; Artio Run reads it.
  - The PySpark engine refuses a delivery target
    (`DELIVERY_REQUIRES_GO_ENGINE`).
- The run result carries `reveals`: per revealed column, the requests the
  vault answered, the values they carried and the vault's `X-Request-Id`
  of each (at most 10,000, then `requestIdsTruncated`), and on a failed run
  the request that failed, whose id the error message also names
  ([docs/REVEAL.md](docs/REVEAL.md#accounting)).

### Changed

- The iceberg-go fork is required at its release tag,
  `third_party/iceberg-go/v0.8.0-artio.2` (Kerberos), instead of a
  pseudo-version.

## v1.4.3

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
