# shellcheck shell=bash
# shellcheck disable=SC2154 # arch is set by artio-ingest tests/kerberos-cdp/run.sh, which sources this file
# artio-etl against a kerberised cluster shaped like Cloudera Base 7.3.1 SP3.
# Not run on its own: artio-ingest's tests/kerberos-cdp/run.sh sources it (KRB_EXTRA_STEP) once
# artio-load has committed cdp.accounts into the kerberised Hive Metastore,
# on HDFS nameservice1 (two NameNodes in HA), in an encryption zone, with
# hadoop.rpc.protection and dfs.data.transfer.protection at privacy. The CI
# job kerberos-cdp checks artio-ingest out at a pinned commit and runs it.
#
# artio-etl reads that table and writes cdp.etl_accounts beside it, through
# the same metastore and HDFS, with the catalogs file a CDP deployment would
# carry: the client configuration directory and a keytab login. Spark 3.5.4
# with Iceberg 1.5.2 (Kerberos, Java 17) reads it back value by value, every
# file it wrote is checked to be encrypted on disk, and a wrong keytab is
# refused.
#
# From run.sh: P, WORK, REALM, log, in_spark, spark_sql, expect_refusal.

ETL_HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
ETL_ROOT=$(cd "$ETL_HERE/../.." && pwd)

log "build artio-etl for linux/$arch"
(cd "$ETL_ROOT" && CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -o "$WORK/artio-etl" ./cmd/artio-etl)
mkdir -p "$WORK/etl"
cp "$WORK/artio-etl" "$ETL_HERE/pipeline.json" "$ETL_HERE/read.sql" "$WORK/etl/"
etl_catalogs() { # etl_catalogs <principal> <keytab name>
	cat <<EOF
{"cdp": {"kind": "hive", "access": "readwrite", "warehouse": "hdfs://nameservice1/warehouse",
         "properties": {"uri": "thrift://localhost:29083",
                        "hadoop.conf-dir": "/conf/hadoop",
                        "kerberos.principal": "$1@$REALM",
                        "kerberos.keytab": "/conf/keytabs/$2.keytab",
                        "kerberos.krb5-conf": "/conf/krb5.conf"}}}
EOF
}
etl_catalogs artio artio >"$WORK/etl/catalogs.json"
etl_catalogs artio wrong >"$WORK/etl/wrong-catalogs.json"
echo '{}' >"$WORK/etl/connections.json"
docker cp "$WORK/etl" "$P-spark:/etl" >/dev/null
etl_run() { # etl_run <catalogs file>
	docker exec -w /etl "$P-spark" /etl/artio-etl run --file /etl/pipeline.json \
		--catalogs-file "/etl/$1" --connections-file /etl/connections.json \
		--warehouse /etl/out --manifest-dir /etl/manifests
}

log "artio-etl reads cdp.accounts and writes cdp.etl_accounts, Kerberos as artio@$REALM"
etl_run catalogs.json 2>&1 | tail -5

log "check: every file of cdp.etl_accounts is encrypted on disk"
docker exec "$P-cluster" java -Djava.security.krb5.conf=/conf/krb5.conf -cp '/cluster/classes:/cluster/lib/*' \
	com.xogtatech.artio.kerberos.SecureCdpCluster verify /conf/hadoop /cluster/services.keytab \
	"hdfs/localhost@$REALM" /warehouse/cdp.db/etl_accounts landing-key 2>&1 | grep -E '^(ENCRYPTION_ZONE|NOT_ENCRYPTED|PLAINTEXT)'

log "read: Spark 3.5.4 + Iceberg 1.5.2 reads cdp.etl_accounts"
spark_sql -f /etl/read.sql 2>"$WORK/etl-spark.err" | grep -E '^etl_accounts[[:space:]]' | tr -d '\r' |
	sed 's/[[:space:]]*$//' >"$WORK/etl-spark.tsv" || { tail -40 "$WORK/etl-spark.err"; exit 1; }
if diff -u "$ETL_HERE/expected.tsv" "$WORK/etl-spark.tsv"; then
	echo "spark: cdp.etl_accounts matches artio-etl's tests/kerberos-cdp/expected.tsv"
else
	echo "spark: cdp.etl_accounts differs from tests/kerberos-cdp/expected.tsv" >&2
	exit 1
fi

expect_refusal "artio-etl with a keytab that is not artio's" "is not the principal's current key" \
	etl_run wrong-catalogs.json
