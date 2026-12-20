#!/usr/bin/env bash
# Cloudera Base on premises compatibility for the Go engine: it reads an
# Iceberg table the platform floor's own Spark wrote, and writes tables its
# engines read. The floor is 7.3.1 SP3 (7.3.1.500). Cloudera's binaries are
# not public, so the Apache releases of the same versions stand in:
#
#   Hive Metastore + HiveServer2   apache/hive:3.1.3 (Cloudera: Hive 3.1.3000)
#   Spark 3.5.4 + Iceberg 1.5.2    apache/spark:3.5.4-scala2.12-java17-ubuntu
#                                  + iceberg-spark-runtime-3.5_2.12-1.5.2
#   Hive's Iceberg storage handler iceberg-hive-runtime-1.5.2 + iceberg-hive3-1.5.2
#   Impala 4.4                     apache/impala:4.4.1-* (CDP_IMPALA=1; impala.sh)
#
# 7.3.5.0 is the same run with CDP_SPARK_IMAGE (3.5.8), CDP_ICEBERG_VERSION
# (1.10.1) and CDP_IMPALA_TAG (4.5.0). Iceberg stopped publishing a Hive
# runtime after 1.6, so Hive always reads through CDP_HIVE_ICEBERG_VERSION's
# (1.5.2); CDP_HIVE=0 leaves Hive out where a run would only repeat it.
#
# 1. Spark creates cdp.src_orders (format v2, days + bucket partitions,
#    merge-on-read) through the metastore (seed.sql).
# 2. artio-etl runs pipeline.json through the same metastore: an append to
#    cdp.etl_orders and an SCD2 history in cdp.etl_dim.
# 3. Spark updates one order merge-on-read (change.sql): a position delete
#    artio-etl has to apply. artio-etl runs again.
# 4. Spark answers read.sql (expected.tsv); Hive reads every row back
#    (hive-read.sql, hive-expected.tsv).
# 5. With CDP_IMPALA=1, steps 1-3 again through the metastore Impala's
#    quickstart ships, and Impala answers read.sql (impala.sh).
#
#   tests/cdp-compat/run.sh   (CDP_KEEP=1 leaves the containers up;
#                              CDP_JAR_DIR=<dir> keeps the jars between runs)
#
# Everything it creates is named $CDP_PREFIX-* (default artio-etl-cdp) and
# removed on exit, images it pulled included unless CDP_KEEP_IMAGES=1. Nothing
# is bind-mounted: files go in with docker cp.
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
ROOT=$(cd "$HERE/../.." && pwd)
P=${CDP_PREFIX:-artio-etl-cdp}
HIVE_IMAGE=${CDP_HIVE_IMAGE:-apache/hive:3.1.3}
SPARK_IMAGE=${CDP_SPARK_IMAGE:-apache/spark:3.5.4-scala2.12-java17-ubuntu}
ICEBERG=${CDP_ICEBERG_VERSION:-1.5.2}
HIVE_ICEBERG=${CDP_HIVE_ICEBERG_VERSION:-1.5.2}
HIVE=${CDP_HIVE:-1}
# shellcheck disable=SC2034 # read by impala.sh, which this script sources
IMPALA_TAG=${CDP_IMPALA_TAG:-4.4.1}
MAVEN=https://repo1.maven.org/maven2/org/apache/iceberg
WORK=$(mktemp -d "${TMPDIR:-/tmp}/artio-etl-cdp.XXXXXX")
JARS=${CDP_JAR_DIR:-$WORK/jars}
PULLED=()

log() { printf '\n== %s\n' "$*"; }

pull() {
	if ! docker image inspect "$1" >/dev/null 2>&1; then
		docker pull -q "$1" >/dev/null
		PULLED+=("$1")
	fi
}

cleanup() {
	local rc=$?
	if [ "$rc" -ne 0 ]; then
		for c in hms hs2 spark cdphms spark2 impala-catalogd impala-statestored impalad; do
			docker ps -a --format '{{.Names}}' | grep -qx "$P-$c" || continue
			echo "--- last lines of $P-$c"
			docker logs --tail 40 "$P-$c" 2>&1 | grep -v -E '^SLF4J|^\s+at ' || true
		done
	fi
	if [ -z "${CDP_KEEP:-}" ]; then
		docker rm -f "$P-hms" "$P-hs2" "$P-spark" "$P-cdphms" "$P-spark2" "$P-impala-statestored" \
			"$P-impala-catalogd" "$P-impalad" "$P-impala-client" >/dev/null 2>&1 || true
		docker volume rm "$P-wh" "$P-wh2" >/dev/null 2>&1 || true
		docker network rm "$P-net" >/dev/null 2>&1 || true
		if [ -z "${CDP_KEEP_IMAGES:-}" ] && [ ${#PULLED[@]} -gt 0 ]; then
			docker image rm "${PULLED[@]}" >/dev/null 2>&1 || true
		fi
	fi
	rm -rf "$WORK"
	exit "$rc"
}
trap cleanup EXIT

wait_for() { # wait_for <what> <seconds> <command...>
	local what=$1 limit=$2 start=$SECONDS
	shift 2
	until "$@" >/dev/null 2>&1; do
		if [ $((SECONDS - start)) -ge "$limit" ]; then
			echo "timed out after ${limit}s waiting for $what" >&2
			return 1
		fi
		sleep 3
	done
}

answers() { grep -E '^etl_(orders|dim)[[:space:]]' | tr -d '\r' | sed 's/[[:space:]]*$//'; }

check() { # check <engine> <answers file>
	if diff -u "$HERE/expected.tsv" "$2"; then
		echo "$1: all $(wc -l <"$2" | tr -d ' ') checks match expected.tsv"
	else
		echo "$1: answers differ from expected.tsv" >&2
		return 1
	fi
}

arch=$(docker version -f '{{.Server.Arch}}')
log "build artio-etl for linux/$arch"
mkdir -p "$WORK/stage" "$JARS"
(cd "$ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -o "$WORK/stage/artio-etl" ./cmd/artio-etl)
cp "$HERE"/pipeline.json "$HERE"/seed.sql "$HERE"/change.sql "$HERE"/read.sql "$WORK/stage/"

log "fetch the Iceberg runtimes: Spark $ICEBERG, Hive $HIVE_ICEBERG"
fetch() { # fetch <artifact> <version>
	[ -s "$JARS/$1-$2.jar" ] ||
		curl -fsSL --retry 6 --retry-all-errors --retry-delay 10 -o "$JARS/$1-$2.jar" "$MAVEN/$1/$2/$1-$2.jar"
}
fetch iceberg-spark-runtime-3.5_2.12 "$ICEBERG"
for a in iceberg-hive-runtime iceberg-hive3; do fetch "$a" "$HIVE_ICEBERG"; done

log "start the Hive Metastore ($HIVE_IMAGE) and Spark ($SPARK_IMAGE)"
pull "$HIVE_IMAGE"
pull "$SPARK_IMAGE"
docker network create "$P-net" >/dev/null
docker volume create "$P-wh" >/dev/null
docker run --rm -u 0 -v "$P-wh:/warehouse" --entrypoint chmod "$SPARK_IMAGE" 1777 /warehouse
docker run -d --name "$P-hms" --network "$P-net" --platform linux/amd64 \
	-e SERVICE_NAME=metastore \
	-e SERVICE_OPTS="-Dhive.metastore.warehouse.dir=file:///warehouse" \
	-v "$P-wh:/warehouse" "$HIVE_IMAGE" >/dev/null
docker create --name "$P-hs2" --network "$P-net" --platform linux/amd64 \
	-e SERVICE_NAME=hiveserver2 -e IS_RESUME=true \
	-e SERVICE_OPTS="-Dhive.metastore.uris=thrift://$P-hms:9083" \
	-v "$P-wh:/warehouse" "$HIVE_IMAGE" >/dev/null
for a in iceberg-hive-runtime iceberg-hive3; do
	docker cp "$JARS/$a-$HIVE_ICEBERG.jar" "$P-hs2:/opt/hive/lib/" >/dev/null
done
docker cp "$HERE/hive-read.sql" "$P-hs2:/tmp/hive-read.sql" >/dev/null
docker run -d --name "$P-spark" --network "$P-net" -u 0 -v "$P-wh:/warehouse" \
	--entrypoint sleep "$SPARK_IMAGE" infinity >/dev/null
docker exec "$P-spark" mkdir -p /work
docker cp "$WORK/stage/." "$P-spark:/work/" >/dev/null
docker cp "$JARS/iceberg-spark-runtime-3.5_2.12-$ICEBERG.jar" "$P-spark:/opt/spark/jars/" >/dev/null
wait_for "the metastore" 300 docker exec "$P-hms" bash -c 'exec 3<>/dev/tcp/127.0.0.1/9083'

# The Spark container and metastore the next steps use; impala.sh switches both.
SPARK=$P-spark
HMS=$P-hms
spark_sql() {
	docker exec "$SPARK" /opt/spark/bin/spark-sql -S \
		--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
		--conf spark.sql.catalog.spark_catalog=org.apache.iceberg.spark.SparkSessionCatalog \
		--conf spark.sql.catalog.spark_catalog.type=hive \
		--conf "spark.hadoop.hive.metastore.uris=thrift://$HMS:9083" \
		--conf spark.ui.enabled=false "$@"
}

etl() {
	docker exec -w /work "$SPARK" /work/artio-etl run --file /work/pipeline.json \
		--catalogs-file /work/catalogs.json --connections-file /work/connections.json --warehouse /work/out --manifest-dir /work/manifests
}

# Steps 1-3, through $HMS from $SPARK.
pipeline() {
	cat >"$WORK/catalogs.json" <<EOF
{"cdp": {"kind": "hive", "access": "readwrite", "warehouse": "file:///warehouse",
         "properties": {"uri": "thrift://$HMS:9083"}}}
EOF
	echo '{}' >"$WORK/connections.json"
	docker cp "$WORK/catalogs.json" "$SPARK:/work/catalogs.json" >/dev/null
	docker cp "$WORK/connections.json" "$SPARK:/work/connections.json" >/dev/null

	log "Spark writes the source table"
	spark_sql -f /work/seed.sql 2>"$WORK/seed.err" || { cat "$WORK/seed.err"; exit 1; }

	log "artio-etl, first run"
	etl
	log "Spark updates order 1 (merge-on-read), artio-etl runs again"
	spark_sql -f /work/change.sql 2>"$WORK/change.err" || { cat "$WORK/change.err"; exit 1; }
	etl
}
pipeline

log "read: Spark $(docker exec "$SPARK" /opt/spark/bin/spark-submit --version 2>&1 | grep -o 'version [0-9.]*' | head -1) + Iceberg $ICEBERG"
spark_sql -f /work/read.sql 2>"$WORK/spark.err" | answers >"$WORK/spark.tsv" || { cat "$WORK/spark.err"; exit 1; }
check "spark" "$WORK/spark.tsv"

if [ "$HIVE" = 1 ]; then
	log "read: Hive 3.1.3 through Iceberg $HIVE_ICEBERG's storage handler"
	docker start "$P-hs2" >/dev/null
	beeline() { docker exec "$P-hs2" beeline -u jdbc:hive2://localhost:10000 --silent=true \
		--showHeader=false --outputformat=tsv2 "$@"; }
	wait_for "HiveServer2" 300 beeline -e 'SELECT 1'
	# Row by row through fetch tasks; hive-read.sql says why not aggregates.
	beeline -f /tmp/hive-read.sql 2>"$WORK/hive.err" | grep -E '^etl_(orders|dim)[[:space:]]' |
		tr -d '\r' | LC_ALL=C sort >"$WORK/hive.tsv" || true
	if diff -u "$HERE/hive-expected.tsv" "$WORK/hive.tsv"; then
		echo "hive: all $(wc -l <"$WORK/hive.tsv" | tr -d ' ') rows match hive-expected.tsv"
	else
		grep -v -E '^SLF4J|^\s+at ' "$WORK/hive.err" | tail -40
		exit 1
	fi
fi

if [ -n "${CDP_IMPALA:-}" ]; then
	# shellcheck source=impala.sh
	. "$HERE/impala.sh"
fi

log "Cloudera Base compatibility (artio-etl): passed"
