#!/bin/sh
# Authorised reads end to end: real Artio Custody and Artio Keyring, data
# protected through their APIs, revealed by the Artio reveal jar on each Spark.
#
#   CUSTODY_SRC=<artio-custody checkout> KEYRING_SRC=<artio-keyring checkout> \
#   ARTIO_REVEAL_JAR=<artio-reveal-spark_2.12.jar> \
#   ci/reveal-e2e.sh <python with pyspark A> [<python with pyspark B> ...]
#
# The vaults run as their READMEs run them locally ("Run locally" in
# artio-custody, the daemon in artio-keyring), from source, against one
# Postgres container; the gateway and Keyring load a reveal policy with
# Custody's test issuer (core/cmd/revealtoken) standing in for Orchestra's.
# Needs Go, Docker and Java. Everything it starts is stopped on exit.
set -eu
# Credentials and keys are written below; the services refuse any file that
# group or other can read.
umask 077
# Every link here is plain http on 127.0.0.1 (gateway, vaultsvc, tokenize,
# Keyring and the reveal client). Artio's own links are https only; plain
# http to a loopback address is the development exception, opted into here
# for every service this script starts.
export ARTIO_ALLOW_LOOPBACK_HTTP=1

: "${CUSTODY_SRC:?set CUSTODY_SRC to an artio-custody checkout}"
: "${KEYRING_SRC:?set KEYRING_SRC to an artio-keyring checkout}"
: "${ARTIO_REVEAL_JAR:?set ARTIO_REVEAL_JAR to the Scala 2.12 reveal jar}"
[ $# -ge 1 ] || { echo "usage: $0 <python with pyspark> ..." >&2; exit 2; }

here=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
root=$(dirname "$here")
work=$(mktemp -d)
pg=reveal-e2e-pg-$$
pgport=${REVEAL_E2E_PGPORT:-55491}
gw=127.0.0.1:${REVEAL_E2E_GATEWAY_PORT:-18560}
kr=127.0.0.1:${REVEAL_E2E_KEYRING_PORT:-18561}
pids=""

stop() {
	for pid in $pids; do kill "$pid" 2>/dev/null || true; done
	docker rm -f "$pg" >/dev/null 2>&1 || true
	rm -rf "$work"
}
trap stop EXIT
trap 'exit 1' INT TERM
say() { printf '\n== %s\n' "$*"; }
# wait_for <what> <log> <command...>: up to a minute, then the log's tail.
wait_for() {
	what=$1 log=$2
	shift 2
	tries=0
	until "$@" >/dev/null 2>&1; do
		tries=$((tries + 1))
		if [ $tries -ge 60 ]; then
			echo "$what did not come up; the last of $log:" >&2
			tail -5 "$log" >&2
			exit 1
		fi
		sleep 1
	done
}

say "Postgres"
docker run -d --name "$pg" -e POSTGRES_PASSWORD=dev -p "127.0.0.1:$pgport:5432" postgres:17-alpine >/dev/null
wait_for Postgres /dev/null docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres -q
docker exec "$pg" psql -U postgres -q -c "CREATE DATABASE tokenization" -c "CREATE DATABASE artio_keyring"

say "build"
bin=$work/bin
mkdir -p "$bin"
(cd "$CUSTODY_SRC/core" && go build -o "$bin/" ./cmd/schemagen ./cmd/shardinit ./cmd/revealtoken)
(cd "$CUSTODY_SRC/hmacsvc" && go build -o "$bin/" ./cmd/hmacsvc)
(cd "$CUSTODY_SRC/vaultsvc" && go build -o "$bin/" ./cmd/vaultsvc)
(cd "$CUSTODY_SRC/tokenizesvc" && go build -o "$bin/" ./cmd/tokenize)
(cd "$CUSTODY_SRC/gateway" && go build -o "$bin/" ./cmd/gateway)
(cd "$KEYRING_SRC/keyvault" && go build -o "$bin/" ./cmd/artio-keyringd)

say "secrets, issuer and reveal policies"
s=$work/state
mkdir -p "$s"
chmod 700 "$s"
(
	umask 077
	printf 'k_index:1:%s\ndek:1:%s\n' "$(openssl rand -hex 32)" "$(openssl rand -hex 32)" >"$s/keys.txt"
	echo "postgres://postgres:dev@127.0.0.1:$pgport/tokenization?sslmode=disable" >"$s/custody-dsn"
	echo "postgres://postgres:dev@127.0.0.1:$pgport/artio_keyring?sslmode=disable" >"$s/keyring-dsn"
	printf 'tokenize-service-store-credential-01' >"$s/store-cred"
	printf 'source-loader-credential-0000001' >"$s/loader-cred"
	openssl rand -hex 32 >"$s/kek"
	openssl rand -hex 32 >"$s/kek-restricted"
	openssl rand -hex 24 >"$s/api-token"
	openssl rand -hex 24 >"$s/capability"
)
# The gateway keeps each reveal grant's counters (volume window, rate bucket,
# per-run count) in vaultsvc's Postgres, the tables schemagen creates below,
# through vaultsvc's /v1/reveal/state routes; its vault principal needs
# vault:reveal-state for them, or every reveal is refused 503 "state".
cat >"$s/vault-principals.json" <<'EOF'
{"tokenize-service-store-credential-01": {"Name": "tokenize-svc", "Capabilities": ["vault:store"], "MaxRows": 100000},
 "gateway-to-vault-credential-000001": {"Name": "gateway", "Capabilities": ["vault:fetch", "vault:reveal-state"], "MaxRows": 1000, "CDEAttested": true}}
EOF
cat >"$s/gw-principals.json" <<'EOF'
{"source-loader-credential-0000001": {"name": "source-loader", "capabilities": ["api:batch-tokenize"],
  "max_rows": 10000, "rate_per_second": 1000000, "burst": 1000000}}
EOF
echo '{"tokenize": "unused", "vault": "gateway-to-vault-credential-000001"}' >"$s/gw-upstream.json"
"$bin/revealtoken" -keygen -key "$s/issuer.pem" -jwks "$s/jwks.json"
not_after=$(date -u -d '+1 day' +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -v+1d +%Y-%m-%dT%H:%M:%SZ)
for vault in custody keyring; do
	class=pci attest='"cde_attested": true,'
	[ $vault = keyring ] && class=pii attest=''
	cat >"$s/reveal-policy-$vault.json" <<EOF
{"issuers": [{"issuer": "https://ci.artio.local/identity", "jwks_file": "jwks.json"}],
 "grants": [
  {"id": "reveal-demo", "principal": "etl/reveal-demo", "purposes": ["chargeback"], "columns": ["*"],
   "classes": ["$class"], "max_rows_per_request": 10000, "max_rows": 100000, "window": "24h",
   "rate_per_second": 1000000, $attest "not_after": "$not_after"},
  {"id": "reveal-capped", "principal": "etl/reveal-capped", "purposes": ["chargeback"], "columns": ["*"],
   "classes": ["$class"], "max_rows_per_request": 10, "max_rows": 10, "window": "24h",
   "rate_per_second": 1000, $attest "not_after": "$not_after"},
  {"id": "reveal-lost", "principal": "etl/reveal-lost", "purposes": ["chargeback"], "columns": ["*"],
   "classes": ["$class"], "max_rows_per_request": 10, "max_rows": 10, "window": "24h",
   "rate_per_second": 1000, $attest "not_after": "$not_after"}]}
EOF
done
tokens=$work/tokens
mkdir -p "$tokens"
for sub in reveal-demo reveal-capped reveal-lost stranger; do
	principal=etl/$sub
	[ $sub = stranger ] && principal=marketing/campaigns
	"$bin/revealtoken" -key "$s/issuer.pem" -iss https://ci.artio.local/identity \
		-aud artio-custody,artio-keyring -sub "$principal" -run-id "ci-$sub" -ttl 1h >"$tokens/$sub.jwt"
done

say "Artio Custody (hmacsvc, vaultsvc, tokenize, gateway)"
logs=$work/logs
mkdir -p "$logs"
"$bin/schemagen" -partitions 8 | docker exec -i "$pg" psql -U postgres -d tokenization -q -v ON_ERROR_STOP=1
"$bin/shardinit" -dir "$s/shards" -partitions 8 >/dev/null
sock=$(mktemp -u /tmp/reveal-e2e-hmac.XXXXXX)
"$bin/hmacsvc" -socket "$sock" -key-file "$s/keys.txt" -dev-allow-unprotected-memory >"$logs/hmacsvc.log" 2>&1 &
pids="$pids $!"
VAULT_DSN_FILE=$s/custody-dsn "$bin/vaultsvc" -addr 127.0.0.1:18562 -key-file "$s/keys.txt" \
	-principals "$s/vault-principals.json" -dev-allow-unprotected-memory -dev-allow-plaintext >"$logs/vaultsvc.log" 2>&1 &
pids="$pids $!"
wait_for vaultsvc "$logs/vaultsvc.log" grep -q 'vault service listening' "$logs/vaultsvc.log"
wait_for hmacsvc "$logs/hmacsvc.log" test -S "$sock"
TOKENIZE_DSN_FILE=$s/custody-dsn VAULT_CREDENTIAL_FILE=$s/store-cred "$bin/tokenize" -addr 127.0.0.1:18563 \
	-hmac-socket "$sock" -shard-dir "$s/shards" -partitions 8 -vault-endpoint http://127.0.0.1:18562 \
	-dev-allow-unreplicated -dev-allow-plaintext >"$logs/tokenize.log" 2>&1 &
pids="$pids $!"
"$bin/gateway" -addr "$gw" -tokenize-upstream http://127.0.0.1:18563 -vault-upstream http://127.0.0.1:18562 \
	-principals "$s/gw-principals.json" -upstream-credentials "$s/gw-upstream.json" \
	-reveal-policy "$s/reveal-policy-custody.json" -tokenize-floor 100ms -dev-allow-plaintext >"$logs/gateway.log" 2>&1 &
pids="$pids $!"

say "Artio Keyring"
export ARTIO_KEYRING_DSN_FILE=$s/keyring-dsn ARTIO_KEYRING_KEK_FILE=$s/kek \
	ARTIO_KEYRING_KEK_RESTRICTED_FILE=$s/kek-restricted ARTIO_KEYRING_API_TOKEN_FILE=$s/api-token \
	ARTIO_KEYRING_RESTRICTED_CAPABILITY_FILE=$s/capability
# One throwaway database and no standby: the gate is skipped, and Keyring asks
# for this acknowledgement in so many words before it mints without one.
export ARTIO_KEYRING_ACCEPT_UNREPLICATED_KEYS="i accept that keys minted now may not survive a failover"
"$bin/artio-keyringd" -migrate -dev-allow-unprotected-memory >"$logs/keyring-migrate.log" 2>&1
"$bin/artio-keyringd" -addr "$kr" -dev-allow-plaintext -dev-allow-unprotected-memory \
	-skip-replication-gate "single-node CI database" -reveal-policy "$s/reveal-policy-keyring.json" \
	>"$logs/keyringd.log" 2>&1 &
pids="$pids $!"
wait_for gateway "$logs/gateway.log" curl -sf "http://$gw/health"
wait_for artio-keyringd "$logs/keyringd.log" curl -sf "http://$kr/readyz"
grep -h '"reveal policy loaded' "$logs/gateway.log" "$logs/keyringd.log" | cut -c1-160

say "protect: card numbers through Custody, emails through Keyring"
data=$work/data
python3 "$here/reveal_e2e.py" protect --custody "http://$gw" --keyring "http://$kr" \
	--loader-credential "$s/loader-cred" --keyring-token "$s/api-token" --out "$data"

for py in "$@"; do
	say "reveal on $("$py" -c 'import pyspark, sys; print("pyspark", pyspark.__version__, "python", sys.version.split()[0])')"
	"$py" "$here/reveal_e2e.py" reveal --custody "http://$gw" --keyring "http://$kr" --jar "$ARTIO_REVEAL_JAR" \
		--data "$data" --tokens "$tokens" --engine-src "$root/pyspark/engine/src"
done

say "an answer that is lost on its way, asked for again"
python3 "$here/reveal_e2e.py" lost --custody "http://$gw" --keyring "http://$kr" --data "$data" --tokens "$tokens"

say "audit at the vaults"
python3 "$here/reveal_e2e.py" audit --data "$data" "$logs/gateway.log" "$logs/keyringd.log"
