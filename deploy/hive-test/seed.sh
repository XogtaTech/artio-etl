#!/usr/bin/env bash
#
# Provisions the metastore's database. Run once, after `docker-compose up -d
# postgres` and before starting the metastore.
#
# Two things here are not obvious, and both were learned in
# artio-dr/docker/test rather than here:
#
# 1. Postgres 15 negotiates SCRAM-SHA-256, and the JDBC driver shipped in
#    apache/hive 3.1.3 predates SCRAM support — the metastore dies with
#    "authentication type 10 is not supported". The user is switched to md5.
#
# 2. `schematool -initSchema` hangs or core-dumps the JVM under x86 emulation
#    on Apple Silicon. Hive ships the same schema as plain SQL, which psql
#    applies in seconds and deterministically, so schematool is never run and
#    the container sets IS_RESUME=true to keep it that way.
set -euo pipefail

PG=artio-etl-hive-pg
DB=metastore_artio_etl
WAREHOUSE="$(cd "$(dirname "$0")" && pwd)/warehouse"
psql() { docker exec "$PG" psql -U hive "$@"; }

# The metastore runs as uid 1000 and creates each database directory itself,
# so the warehouse has to be writable by it. The bind mount carries the host's
# mode through, and 0777 is the only thing that is true for any host uid.
mkdir -p "$WAREHOUSE"
chmod 777 "$WAREHOUSE"

echo "==> waiting for Postgres"
for _ in $(seq 1 60); do
  docker exec "$PG" pg_isready -U hive >/dev/null 2>&1 && break
  sleep 1
done
docker exec "$PG" pg_isready -U hive >/dev/null || { echo "    Postgres never came up"; exit 1; }

echo "==> Postgres auth: SCRAM -> md5 for the Hive JDBC driver"
docker exec "$PG" bash -c "sed -i 's/scram-sha-256/md5/g' /var/lib/postgresql/data/pg_hba.conf"
psql -d postgres -qc "SET password_encryption='md5'; ALTER USER hive WITH PASSWORD 'hive123';"
psql -d postgres -qc "SELECT pg_reload_conf();" > /dev/null

echo "==> creating $DB"
psql -d postgres -qc "CREATE DATABASE $DB;" 2>/dev/null || echo "    exists"

tables=$(psql -tAd "$DB" -c "SELECT count(*) FROM information_schema.tables WHERE table_schema='public';" 2>/dev/null || echo 0)
if [ "$tables" -gt 50 ]; then
  echo "==> schema already present ($tables tables)"
else
  echo "==> applying Hive's own schema SQL (no JVM)"
  tmp=$(mktemp -d)
  cid=$(docker create --entrypoint /bin/true apache/hive:3.1.3)
  docker cp "$cid:/opt/hive/scripts/metastore/upgrade/postgres/." "$tmp" >/dev/null
  docker rm -f "$cid" >/dev/null
  docker cp "$tmp" "$PG":/tmp/pgschema >/dev/null
  rm -rf "$tmp"
  docker exec -w /tmp/pgschema "$PG" \
    psql -U hive -d "$DB" -q -v ON_ERROR_STOP=1 -f hive-schema-3.1.0.postgres.sql
fi

echo "==> pointing the default database at the local warehouse"
psql -d "$DB" -qc "UPDATE \"DBS\" SET \"DB_LOCATION_URI\" = 'file:$WAREHOUSE' WHERE \"NAME\" = 'default';"

echo "==> done. Start the metastore with:  docker-compose up -d metastore"
