# A Hive Metastore to test the `hive` catalog kind against

Brings up a metastore that genuinely serves, so the live tests in
`internal/sources` and `internal/targets` can create Iceberg tables in it and
write data through them.

```sh
docker-compose up -d postgres
./seed.sh
docker-compose up -d metastore

# both live tests; each skips without the variable
ARTIO_HIVE_TEST_URI=thrift://127.0.0.1:9083 go test ./internal/sources/ -run Hive -v
ARTIO_HIVE_TEST_URI=thrift://127.0.0.1:9083 go test ./internal/targets/ -run Hive -v
```

Tear down with `docker-compose down -v`, which also discards the metastore
database; `rm -rf warehouse` clears the files.

## What the tests prove

`internal/sources` covers the catalog protocol — create a namespace, create a
table, load it back, list it. `internal/targets` covers the write path with the
same three load modes every other catalog is tested with: overwrite, append,
and an SCD2 merge. Both run over a local warehouse and over HDFS.

The merge is the one worth having. It reads the table back, computes a delta
against it and commits a rewrite, so a catalog that reports success without
moving its pointer fails there and passes everything else.

## Why any of this is unusual

`apache/hive` publishes no arm64 image, so on Apple Silicon the metastore runs
under x86 emulation, and three things follow. Each workaround was worked out in
`artio-dr/docker/test` and is repeated here rather than shared, because that
harness needs an HDFS warehouse and this one needs a warehouse the host can
write to.

**`schematool` is never run.** Under emulation it hangs or core-dumps the JVM.
Hive ships the same schema as plain SQL, which `seed.sh` applies with psql in
seconds, and the container sets `IS_RESUME=true` so it stays unrun.

**`-XX:+UseMembar`.** Under emulation HotSpot's safepoint page-arming fails with
`guarantee(PageArmed == 0)` and the JVM aborts mid-startup. The flag swaps that
mechanism for memory barriers. Harmless on a native amd64 host.

**Postgres, not Derby, and its auth downgraded.** Postgres 15 negotiates
SCRAM-SHA-256 and the JDBC driver in `apache/hive:3.1.3` predates SCRAM, so the
metastore dies with "authentication type 10 is not supported"; `seed.sh`
switches the user to md5.

A metastore that failed any of these still opens port 9083, because Docker's
proxy accepts and closes. That reads at the client as `EOF` on the first call
and is easy to mistake for a broken client — it cost an afternoon.

## Startup is flaky

Under emulation the metastore sometimes never finishes starting: 200% CPU,
nothing in the log past `Starting Hive Metastore Server`, and the port open
but no answer. Restarting clears it. Measured across restarts of one
configuration, two starts in three came up in 15-20 seconds and the third did
not come up at all, so **treat a wedged start as noise and restart it**
rather than looking for a cause in the configuration.

Two things follow. `Starting Hive Metastore Server` is printed by the
launcher *before* the server binds, so it is not a readiness signal. Neither
is an open port — `nc -z` from the host succeeds against Docker's proxy while
the JVM is still wedged, which is how a wedged metastore comes back as a
puzzling `EOF` mid-test. The only honest readiness check is a Thrift call
that answers, which is what the live tests are:

```sh
until ARTIO_HIVE_TEST_URI=thrift://127.0.0.1:9083 \
      go test ./internal/sources/ -run Hive -count=1 >/dev/null 2>&1; do
  sleep 5
done
```

## The same tests over HDFS

The metastore above keeps its warehouse on a local disk, which is enough to
prove the catalog protocol and the commit path but is not what a Hive
deployment looks like. `artio-dr/docker/test` already runs an HDFS cluster, so
the same two tests run against it unchanged — only the environment differs.

```sh
# in artio-dr/docker/test
docker build -f Dockerfile.hadoop -t artio-test-hadoop:3.3.6 .
docker-compose up -d postgres primary-nn primary-dn

# back here: the same metastore, warehouse on HDFS, on both networks
docker-compose --profile hdfs up -d metastore-hdfs
```

The tests then have to run **on the cluster's network**, not on the host.
HDFS hands a reader the datanode to fetch each block from, and a datanode
inside Docker is reachable by container hostname or by an address the host
cannot route to — so a client on the macOS host connects to the namenode,
gets a block location, and hangs. This is not specific to the harness; it is
why an HDFS client normally runs inside the cluster's network.

Then, from the repository root:

```sh
docker run --rm --network artio-test_artio-test-net \
  -v "$PWD/..":/src -v "$(go env GOMODCACHE)":/go/pkg/mod -w /src/artio-etl \
  -e ARTIO_HIVE_TEST_URI=thrift://metastore-hdfs:9083 \
  -e ARTIO_HIVE_TEST_WAREHOUSE=hdfs://primary-nn:8020/warehouse \
  -e HADOOP_USER_NAME=root \
  golang:1.26 go test ./internal/sources/ ./internal/targets/ -run Hive -v
```

`hdfs://` reaches the engine through `io/hdfs` in the iceberg-go fork, which
does not exist upstream — the registry there knows `file`, `s3`, `gs` and
`abfss` and nothing else. See `ARTIO-PATCHES.md` in that directory.

### Two things that will stop you

**The namenode enters safe mode when Docker's disk fills**, and stays there:
`Space available on volume '/dev/vdb1' is 0, which is below the configured
reserved amount 104857600`. Every write then fails with `SafeModeException`,
and `hdfs dfsadmin -safemode leave` is undone within seconds by the resource
monitor. The fix is disk, not the flag — `docker builder prune` and
`docker image prune` — and only then leave safe mode.

**Both compose projects have a host named `postgres`.** On the shared network
this metastore would resolve whichever answered first, so it addresses its
database as `artio-etl-hive-pg` instead. A metastore that exits at startup
with a Hikari connection failure is this, not a broken password.

## The warehouse path

The warehouse is bind-mounted into the container **at the same absolute path
the host sees**, because the metastore stores a table's location as a URI and
hands it back verbatim. It sits beside this file rather than under `/tmp`: an
unshared host path is silently replaced by an empty directory inside Docker's
VM, which surfaces much later as `Unable to create database path`. `seed.sh`
also makes it mode 0777, since the metastore runs as uid 1000 and creates each
database directory itself.

The default warehouse is a local directory; the `hdfs` profile above puts it
on HDFS instead. Neither is an object store, and that is the one thing these
tests do not cover: an `s3://` warehouse would need `hadoop-aws` inside the
metastore container, which tests the container rather than this engine. S3 is
covered wherever S3 is covered — what is proven here is the catalog protocol,
the commit path, and that both work over a filesystem that is not local.
