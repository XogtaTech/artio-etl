# A Hive Metastore to test the `hive` catalog kind against

Brings up a metastore that genuinely serves, so the live tests in
`internal/sources` and `internal/targets` can create Iceberg tables in it and
write data through them.

```sh
docker-compose up -d postgres
./seed.sh
docker-compose up -d metastore

# both live tests; each skips without the variable
SNOOK_HIVE_TEST_URI=thrift://127.0.0.1:9083 go test ./internal/sources/ -run Hive -v
SNOOK_HIVE_TEST_URI=thrift://127.0.0.1:9083 go test ./internal/targets/ -run Hive -v
```

Tear down with `docker-compose down -v`, which also discards the metastore
database; `rm -rf warehouse` clears the files.

## What the tests prove

`internal/sources` covers the catalog protocol — create a namespace, create a
table, load it back, list it. `internal/targets` covers the write path with the
same three load modes every other catalog is tested with: overwrite, append,
and an SCD2 merge. The merge is the one worth having. It reads the table back,
computes a delta against it and commits a rewrite, so a catalog that reports
success without moving its pointer fails there and passes everything else.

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
and is easy to mistake for a broken client — it cost an afternoon. Before
suspecting anything in the Go code, check the container's own log for
`Starting Hive Metastore Server`.

## The warehouse path

The warehouse is bind-mounted into the container **at the same absolute path
the host sees**, because the metastore stores a table's location as a URI and
hands it back verbatim. It sits beside this file rather than under `/tmp`: an
unshared host path is silently replaced by an empty directory inside Docker's
VM, which surfaces much later as `Unable to create database path`. `seed.sh`
also makes it mode 0777, since the metastore runs as uid 1000 and creates each
database directory itself.

The warehouse is a local directory rather than an object store, and that limits
what these tests claim. An `s3://` warehouse would need `hadoop-aws` inside the
metastore container — a second emulated-JVM problem that tests the container,
not this engine. What sits under the warehouse is the FileIO's business and is
covered wherever S3 is covered; what is proven here is the catalog protocol and
the commit path.
