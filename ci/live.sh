#!/bin/sh
# The live suites, one database at a time, against a container this script
# starts.
#
#   ci/live.sh postgres|mysql|mongodb|kafka|sqlserver|oracle|clickhouse|trino
#
# ci/check.sh runs everything that needs no server; the suites here skip
# unless an environment variable names a server, so a green check.sh says
# nothing about them. This starts the server each suite's file header
# describes, names it, runs the suite's tests by name, and fails unless every
# one of them PASSED: a test that skipped, or that no longer exists under that
# name, fails the run rather than leaving it green. .github/workflows/live.yml
# runs it nightly, one job per database.
#
# Needs Docker and an amd64 host (the SQL Server and Oracle images have no
# arm64 build). The containers are named artio-live-<db> and left running for
# the logs; `docker rm -f artio-live-<db>` removes one. Every password is a
# throwaway for a container that lives as long as the run.
set -eu

db=${1:?usage: ci/live.sh postgres|mysql|mongodb|kafka|sqlserver|oracle|clickhouse|trino}
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

name=artio-live-$db
work=$(mktemp -d)
pw=Live_ci_2026x
# -race unless ARTIO_LIVE_RACE=0: the race detector found a real race on its
# first nightly run, and it slows the timing-sensitive tests several times
# over, so a run without it tells the two kinds of failure apart.
race=-race
[ "${ARTIO_LIVE_RACE:-1}" = 0 ] && race=""

# wait_for <what> <seconds> <command...>: until the command succeeds.
wait_for() {
	what=$1 limit=$2
	shift 2
	printf 'waiting for %s' "$what"
	i=0
	while [ "$i" -lt "$limit" ]; do
		if "$@" >/dev/null 2>&1; then
			echo " ready after ${i}s"
			return 0
		fi
		i=$((i + 2))
		printf '.'
		sleep 2
	done
	echo " not ready after ${limit}s"
	docker logs --tail 60 "$name" 2>&1 || true
	return 1
}

# The suite: the TestLive* functions of these files, minus the throughput
# benches (they skip unless a BENCH variable asks for a measurement, which is
# not what this run is for).
names() {
	grep -ohE '^func TestLive[A-Za-z0-9_]*' "$@" | sed 's/^func //' | grep -v Bench | sort -u
}

# run <package> <timeout> <files...>: run the files' live tests in the package
# and require a PASS line for each.
run() {
	pkg=$1 timeout=$2
	shift 2
	want=$(names "$@")
	[ -n "$want" ] || { echo "no TestLive functions in $*" >&2; exit 1; }
	pattern="^($(echo "$want" | paste -sd '|' -))\$"
	log="$work/$(echo "$pkg" | tr / _).log"
	echo "== go test $pkg: $(echo "$want" | wc -l | tr -d ' ') tests"
	set +e
	go test "$pkg" -run "$pattern" -count=1 $race -v -timeout "$timeout" >"$log" 2>&1
	status=$?
	set -e
	cat "$log"
	missing=""
	for t in $want; do
		grep -q "^--- PASS: $t " "$log" || missing="$missing $t"
	done
	if [ "$status" -ne 0 ] || [ -n "$missing" ]; then
		echo "::error::$pkg: go test exited $status; not passed:$missing" >&2
		grep -E "^--- (SKIP|FAIL): " "$log" >&2 || true
		exit 1
	fi
	echo "== $pkg: all $(echo "$want" | wc -l | tr -d ' ') passed"
}

docker rm -f "$name" >/dev/null 2>&1 || true

case $db in
postgres)
	# cdc_live_test.go and cdc_changetable_live_test.go: Postgres 16, logical
	# decoding for the first, any database for the change-table driver.
	docker run -d --name "$name" -p 127.0.0.1:55433:5432 \
		-e POSTGRES_PASSWORD=$pw -e POSTGRES_DB=cdc postgres:16 \
		-c wal_level=logical -c max_replication_slots=8 -c max_wal_senders=8 >/dev/null
	wait_for postgres 120 docker exec "$name" pg_isready -U postgres -d cdc -h 127.0.0.1
	docker exec "$name" createdb -U postgres ct
	export ARTIO_CDC_PG_URL="postgresql://postgres:$pw@127.0.0.1:55433/cdc"
	export ARTIO_CDC_CT_URL="postgresql://postgres:$pw@127.0.0.1:55433/ct"
	run ./internal/cdcserve 30m internal/cdcserve/cdc_live_test.go internal/cdcserve/cdc_changetable_live_test.go \
		internal/cdcserve/cdc_time_bounds_pg_live_test.go
	run ./internal/sources 10m internal/sources/session_zone_pg_live_test.go
	run ./internal/cdcserve 15m internal/cdcserve/cdc_memory_pg_live_test.go
	# Compaction racing the stream is a race in the other sense: a timed
	# contest between rewrites and commits. Under -race each commit takes
	# several times as long, the stream never catches up inside the test's
	# two minutes (14 compaction cycles where a plain run makes 64), and it
	# fails on time, not on an answer. It runs without the detector; the
	# detector covers the same commit path in every other suite here.
	race_was=$race
	race=""
	run ./internal/cdcserve 30m internal/cdcserve/cdc_maintenance_live_test.go
	race=$race_was
	;;
mysql)
	docker run -d --name "$name" -p 127.0.0.1:3307:3306 \
		-e MYSQL_ROOT_PASSWORD=$pw -e MYSQL_DATABASE=cdc mysql:8.4 \
		--binlog-format=ROW --binlog-row-image=FULL --gtid-mode=ON --enforce-gtid-consistency=ON \
		--binlog-row-metadata=FULL --server-id=1 >/dev/null
	# The entrypoint starts a temporary server to initialise and then the real
	# one; ask over TCP, which only the real one listens on.
	wait_for mysql 180 docker exec "$name" mysql -h127.0.0.1 -uroot -p$pw -e 'SELECT 1' cdc
	export ARTIO_CDC_MYSQL_URL="mysql://root:$pw@127.0.0.1:3307/cdc"
	run ./internal/cdcserve 30m internal/cdcserve/cdc_mysql_live_test.go internal/cdcserve/cdc_time_bounds_mysql_live_test.go
	run ./internal/sources 10m internal/sources/session_zone_mysql_live_test.go
	run ./internal/cdcserve 15m internal/cdcserve/cdc_memory_mysql_live_test.go
	;;
mongodb)
	# Change streams need a replica set; one member is enough.
	docker run -d --name "$name" -p 127.0.0.1:37017:27017 mongo:7 \
		mongod --replSet rs0 --bind_ip_all --oplogSize 990 >/dev/null
	wait_for mongod 120 docker exec "$name" mongosh --quiet --eval 'db.runCommand({ping:1}).ok'
	docker exec "$name" mongosh --quiet --eval 'rs.initiate({_id:"rs0",members:[{_id:0,host:"127.0.0.1:27017"}]})'
	wait_for primary 120 sh -c "docker exec $name mongosh --quiet --eval 'db.hello().isWritablePrimary' | grep -q true"
	export ARTIO_CDC_MONGO_URL='mongodb://127.0.0.1:37017/?directConnection=true'
	# The oplog-window test: about a gigabyte written to roll the oplog over.
	export ARTIO_CDC_MONGO_ROLL=1
	run ./internal/cdc/mongo 40m internal/cdc/mongo/live_test.go
	;;
kafka)
	docker run -d --name "$name" -p 127.0.0.1:19092:19092 \
		docker.redpanda.com/redpandadata/redpanda:v26.2.8 redpanda start \
		--mode dev-container --smp 1 --memory 1G --reserve-memory 0M --overprovisioned --node-id 0 --check=false \
		--kafka-addr 0.0.0.0:19092 --advertise-kafka-addr 127.0.0.1:19092 \
		--set redpanda.auto_create_topics_enabled=false >/dev/null
	wait_for redpanda 120 docker exec "$name" rpk cluster health --exit-when-healthy -X brokers=127.0.0.1:19092
	export ARTIO_CDC_KAFKA_BROKERS=127.0.0.1:19092
	export ARTIO_CDC_KAFKA_RPK="$name"
	run ./internal/cdc/kafka 30m internal/cdc/kafka/live_test.go
	;;
sqlserver)
	# The Agent runs the capture and cleanup jobs CDC depends on.
	docker run -d --name "$name" -p 127.0.0.1:51433:1433 \
		-e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD=$pw -e MSSQL_AGENT_ENABLED=true \
		mcr.microsoft.com/mssql/server:2022-latest >/dev/null
	sqlcmd="/opt/mssql-tools18/bin/sqlcmd -S 127.0.0.1 -U sa -P $pw -C -b"
	wait_for "sql server" 240 docker exec "$name" $sqlcmd -Q 'SELECT 1'
	docker exec "$name" $sqlcmd -Q 'CREATE DATABASE cdcdb'
	export ARTIO_CDC_MSSQL_URL="sqlserver://sa:$pw@127.0.0.1:51433?database=cdcdb&encrypt=disable"
	run ./internal/cdcserve 40m internal/cdcserve/cdc_mssql_live_test.go internal/cdcserve/cdc_mssql_bench_test.go
	;;
oracle)
	# cdc_oracle_live_test.go's header, step for step: archive logging,
	# supplemental logging, and a common user that can mine from CDB$ROOT and
	# see the pluggable databases' V$ rows (CONTAINER_DATA, docs/CDC.md).
	# The server's own clock is not UTC, as most are not: what the engine
	# reads and the bounds it sends must not depend on it.
	docker run -d --name "$name" -p 127.0.0.1:52176:1521 -e TZ=America/New_York \
		-e ORACLE_PASSWORD=$pw gvenzl/oracle-free:23-slim >/dev/null
	wait_for oracle 900 sh -c "docker logs $name 2>&1 | grep -q 'DATABASE IS READY TO USE!'"
	docker exec -i "$name" sqlplus -s / as sysdba <<-SQL
		WHENEVER SQLERROR EXIT FAILURE
		ALTER SYSTEM SET db_recovery_file_dest_size = 30G SCOPE = BOTH;
		SHUTDOWN IMMEDIATE
		STARTUP MOUNT
		ALTER DATABASE ARCHIVELOG;
		ALTER DATABASE OPEN;
		ALTER PLUGGABLE DATABASE ALL OPEN;
		ALTER PLUGGABLE DATABASE ALL SAVE STATE;
		ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
		CREATE USER c##artiocdc IDENTIFIED BY "$pw" CONTAINER = ALL;
		GRANT CREATE SESSION, SET CONTAINER, LOGMINING, SELECT ANY TRANSACTION, FLASHBACK ANY TABLE,
		      SELECT ANY TABLE, CREATE TABLE, UNLIMITED TABLESPACE, SELECT_CATALOG_ROLE,
		      EXECUTE_CATALOG_ROLE TO c##artiocdc CONTAINER = ALL;
		GRANT EXECUTE ON DBMS_LOGMNR TO c##artiocdc CONTAINER = ALL;
		ALTER USER c##artiocdc SET CONTAINER_DATA = ALL CONTAINER = CURRENT;
		EXIT
	SQL
	export ARTIO_CDC_ORACLE_DSN="oracle://c%23%23artiocdc:$pw@127.0.0.1:52176/FREE"
	export ARTIO_CDC_ORACLE_CONTAINER="$name"
	run ./internal/cdc/oracle 10m internal/cdc/oracle/live_test.go
	run ./internal/cdcserve 60m internal/cdcserve/cdc_oracle_live_test.go
	run ./internal/sources 10m internal/sources/session_zone_oracle_live_test.go
	;;
clickhouse)
	docker run -d --name "$name" -p 127.0.0.1:29000:9000 \
		-e CLICKHOUSE_USER=artio -e CLICKHOUSE_PASSWORD=$pw -e CLICKHOUSE_DB=artio \
		--ulimit nofile=262144:262144 clickhouse/clickhouse-server:26.9.25.15 >/dev/null
	wait_for clickhouse 120 docker exec "$name" clickhouse-client --user artio --password $pw -q 'SELECT 1'
	export ARTIO_LIVE_CLICKHOUSE_URL="clickhouse://artio:$pw@127.0.0.1:29000/artio"
	run ./internal/runner 30m internal/runner/batch_clickhouse_live_test.go
	;;
trino)
	# A memory catalog for the tests' own tables, and the https port with the
	# file password authenticator for the password tests; the plain port keeps
	# serving the rest (allow-insecure-over-http).
	openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=localhost \
		-addext 'subjectAltName=DNS:localhost,IP:127.0.0.1' \
		-keyout "$work/key.pem" -out "$work/cert.pem" 2>/dev/null
	cat "$work/key.pem" "$work/cert.pem" >"$work/trino.pem"
	printf 'connector.name=memory\n' >"$work/memory.properties"
	printf 'password-authenticator.name=file\nfile.password-file=/etc/trino/password.db\n' \
		>"$work/password-authenticator.properties"
	docker run --rm httpd:2.4-alpine htpasswd -nbB -C 10 artio "$pw" | sed '/^$/d' >"$work/password.db"
	docker create --name "$name" -p 127.0.0.1:28090:8080 -p 127.0.0.1:28443:8443 trinodb/trino:484 >/dev/null
	docker cp "$name:/etc/trino/config.properties" "$work/config.properties"
	echo >>"$work/config.properties"
	cat >>"$work/config.properties" <<-PROPS
		http-server.https.enabled=true
		http-server.https.port=8443
		http-server.https.keystore.path=/etc/trino/trino.pem
		http-server.authentication.type=PASSWORD
		http-server.authentication.allow-insecure-over-http=true
		internal-communication.shared-secret=$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n')
	PROPS
	for f in config.properties trino.pem password-authenticator.properties password.db; do
		docker cp "$work/$f" "$name:/etc/trino/$f"
	done
	docker cp "$work/memory.properties" "$name:/etc/trino/catalog/memory.properties"
	docker start "$name" >/dev/null
	wait_for trino 300 sh -c "curl -fsS http://127.0.0.1:28090/v1/info | grep -q '\"starting\":false'"
	export ARTIO_LIVE_TRINO_URL='trino://artio@127.0.0.1:28090/memory/default'
	export ARTIO_LIVE_TRINO_TLS_URL="trino://artio:$pw@127.0.0.1:28443/memory/default"
	export ARTIO_LIVE_TRINO_CERT="$work/cert.pem"
	# The driver parses zone-less values in the process's local zone, which
	# the engine corrects for: run it in two zones, one far from UTC.
	for zone in UTC Asia/Kolkata; do
		echo "== TZ=$zone"
		TZ=$zone
		export TZ
		run ./internal/runner 30m internal/runner/batch_trino_live_test.go
	done
	;;
*)
	echo "unknown database: $db" >&2
	exit 2
	;;
esac
