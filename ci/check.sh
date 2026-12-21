#!/bin/sh
# Everything this engine claims, checked in one command.
#
# The claims are in the tests — that a decimal is exact through every path,
# that a join gives one answer whichever way it is executed, that the memory
# budget is kept or reported, that a spilled column comes back the way it went
# in. A claim nobody runs is a claim about the day it was written, and this
# repository had no gate at all: no workflow, no script, nothing that failed
# when one of them stopped being true.
#
#   ci/check.sh
#
# What it does NOT cover is printed at the end. That list is the point as much
# as the checks are: a gate that quietly covers less than the reader assumes is
# how a guarantee turns back into a habit.
set -eu

root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

echo "== environment"
# What this run was gated against, recorded in the log rather than assumed.
sh ci/environment.sh

echo "== gofmt"
unformatted=$(gofmt -l . | grep -vE 'vendor/|third_party/' || true)
if [ -n "$unformatted" ]; then
	echo "gofmt would rewrite:" >&2
	echo "$unformatted" >&2
	for f in $unformatted; do gofmt -d "$f" >&2; done
	exit 1
fi

echo "== vet"
go vet ./...

echo "== vet -tags odbcsql"
# The ODBC build flavour (DB2, Teradata) is CGO and needs the unixODBC headers;
# the default build must not. Vet it where the headers are (found on the usual
# paths, or through CGO_CFLAGS), say so where they are not.
odbc_inc=""
for d in /opt/homebrew/include /usr/local/include /usr/include; do
	if [ -f "$d/sql.h" ]; then odbc_inc=$d; break; fi
done
if [ -n "$odbc_inc" ] && command -v cc >/dev/null 2>&1; then
	odbc_lib=$(dirname "$odbc_inc")/lib
	CGO_ENABLED=1 CGO_CFLAGS="${CGO_CFLAGS:--I$odbc_inc}" CGO_LDFLAGS="${CGO_LDFLAGS:--L$odbc_lib}" go vet -tags odbcsql ./...
else
	echo "   SKIPPED: no unixODBC headers (sql.h) or C compiler; the odbcsql flavour was not vetted"
fi

echo "== build"
# Into a temporary directory: `go build ./...` writes a binary beside every
# main package, and a gate that leaves the working tree dirty is one whose
# output people learn to ignore.
go build -o "$(mktemp -d)/" ./...

# -race because the engine is concurrent by design: streaming joins probe on
# several workers, targets write several part files, and the progress collector
# is read by an HTTP handler while the run writes to it.
echo "== supported execution contract"
# docs/SUPPORTED.md is generated from internal/envelope. Regenerating it here
# and failing on a difference is what stops the support statement drifting away
# from the engine it describes: the claim and the behaviour are one object, and
# this is the join. internal/envelope's own tests check the other direction —
# that every operation the authoring registry offers is one the planner can
# actually resolve.
go run ./cmd/supported -o "$(mktemp -d)/SUPPORTED.md"
go run ./cmd/supported -o - | diff -u docs/SUPPORTED.md - || {
	echo "docs/SUPPORTED.md is stale; run: go run ./cmd/supported" >&2
	exit 1
}

echo "== shared config schema"
# testdata/config/config-keys.json is a copy of artio-ingest's
# docs/config-keys.json, the keys the connections and catalogs files accept
# (internal/contract, internal/sources test their tables against the copy).
# The copy must equal artio-ingest's, so the readers cannot drift apart. An
# unreachable or missing upstream file fails the check: it is never a pass.
keys_ref=${ARTIO_INGEST_CONFIG_KEYS_REF:-main}
upstream=$(mktemp)
if ! curl -fsSL --retry 3 --retry-delay 5 -o "$upstream" \
	"https://raw.githubusercontent.com/XogtaTech/artio-ingest/$keys_ref/docs/config-keys.json"; then
	echo "could not read artio-ingest's docs/config-keys.json at $keys_ref; the shared config schema was not checked" >&2
	exit 1
fi
diff -u "$upstream" testdata/config/config-keys.json || {
	echo "testdata/config/config-keys.json differs from artio-ingest's docs/config-keys.json at $keys_ref; copy it and update internal/contract and internal/sources" >&2
	exit 1
}

echo "== shared proxy rule"
# testdata/proxy-conformance.json is a copy of artio-ingest's
# docs/proxy-conformance.json, the outbound proxy rule (artio-ingest's
# docs/PROXY.md) as test vectors. internal/proxyenv (Go), services/api's
# egressproxy (Python) and the reveal jar's ProxyEnv (Scala, through
# pyspark/engine/tests/test_reveal_proxy.py) each pass every case. The copy
# must equal artio-ingest's, so the copies of the rule cannot drift apart. An
# unreachable or missing upstream file fails the check: it is never a pass.
vectors_ref=${ARTIO_INGEST_PROXY_VECTORS_REF:-main}
upstream=$(mktemp)
if ! curl -fsSL --retry 3 --retry-delay 5 -o "$upstream" \
	"https://raw.githubusercontent.com/XogtaTech/artio-ingest/$vectors_ref/docs/proxy-conformance.json"; then
	echo "could not read artio-ingest's docs/proxy-conformance.json at $vectors_ref; the shared proxy rule was not checked" >&2
	exit 1
fi
diff -u "$upstream" testdata/proxy-conformance.json || {
	echo "testdata/proxy-conformance.json differs from artio-ingest's docs/proxy-conformance.json at $vectors_ref; copy it and make internal/proxyenv, services/api/egressproxy.py and jvm/reveal's ProxyEnv pass it" >&2
	exit 1
}

echo "== conformance case list"
# testdata/conformance/cases.json is generated by scripts/gen_cases.py, the
# same way docs/SUPPORTED.md is generated above, and the gate below compares it
# against pinned Spark answers. Regenerating it here fails on a case list that
# was edited without being regenerated, and on a key written twice in one of
# the generator's tables (the generator refuses those itself: Python would
# otherwise keep the last entry and drop every case under the first).
if command -v python3 >/dev/null 2>&1; then
	python3 scripts/gen_cases.py | diff -u testdata/conformance/cases.json - >/dev/null || {
		python3 scripts/gen_cases.py >/dev/null
		echo "testdata/conformance/cases.json is stale; run: python3 scripts/gen_cases.py > testdata/conformance/cases.json, then scripts/refresh_conformance.sh" >&2
		exit 1
	}
else
	echo "   SKIPPED: no python3; the case list was not checked against its generator"
fi

echo "== test"
# ARTIO_CHECK_SHORT=1 adds -short to this -race pass. CI sets it: under the
# race detector one test, a million groups of extended aggregates in
# internal/aggregate, peaks at 5 GB resident and an 11 GB footprint, too close
# to a hosted runner's 16. The scale tests -short skips run in the next step
# instead, without -race. Unset, as on a workstation, everything runs here.
short=""
if [ "${ARTIO_CHECK_SHORT:-0}" = 1 ]; then
	short="-short"
	echo "(-short: the scale tests run in the next step, without -race)"
fi
go test ./... -race -count=1 -timeout=900s $short

if [ -n "$short" ]; then
	echo "== scale tests (without -race)"
	# What -short skipped above, apart from the join linearity tests, which the
	# performance floors below run. Every answer is still checked: the million
	# groups against the row path one aggregate at a time (peak 3 GB), the
	# window functions against the reference at 40,000 rows.
	go test ./internal/aggregate/ ./internal/window/ -count=1 -timeout=900s \
		-run '^(TestExtendedAggregatesAtAMillionGroups|TestVectorisedWindowMatchesReference)$'
fi

echo "== performance floors"
# Run verbosely and without -race, for two different reasons. Verbosely because
# the ratios are the record: the floors catch a change of shape and not a
# uniform slowdown, so the numbers have to be readable by somebody comparing
# releases even on the runs that pass. Without -race because the detector's
# overhead is not uniform across input sizes, which is exactly the axis being
# measured — it would be timing the detector.
go test ./internal/joins/ -run 'StaysLinear' -count=1 -v | grep -E 'ratio|--- (PASS|FAIL|SKIP)'


echo "== local API (services/api)"
# The local API's Git publishing and control-plane tests: stdlib only, offline
# (no test reaches a real provider), so they run wherever Python 3 does.
(cd services/api && python3 -m unittest -q)

echo "== pyspark engine"
# The PySpark engine reads the same schema (pyspark/README.md). Its tests and the
# differential run need a venv with Spark importable and a JDK; a machine
# without them says so and goes on, as the ODBC vet does. Run from the
# repository root, `import pyspark` succeeds without Spark: the engine's own
# pyspark/ directory imports as a namespace package. The probe asks for
# pyspark.__version__, which only the real package has (whether pip installed
# it or a .pth points at a local Spark, as pyspark/README.md does).
py=pyspark/.venv/bin/python
spark_ready=""
if [ -x "$py" ] && PYTHONPATH=pyspark/engine/src "$py" -c '
import sys
import pyspark
pyspark.__version__
from etl_engine.spark_env import configure_environment
sys.exit(0 if configure_environment() else 1)' >/dev/null 2>&1; then
	spark_ready=1
fi
if [ -n "$spark_ready" ]; then
	# The Iceberg Spark 4.2 runtime: ETL_ENGINE_ICEBERG_JAR, else the documented
	# default directory (pyspark/README.md). With it the PySpark tests run their
	# real-Iceberg cases and the differential reads and writes Iceberg tables and
	# runs the multi-batch merge scenarios.
	if [ -z "${ETL_ENGINE_ICEBERG_JAR:-}" ]; then
		ETL_ENGINE_ICEBERG_JAR="$(ls "$PWD"/pyspark/.jars/iceberg-spark-runtime-4.2_2.13-*.jar 2>/dev/null | tail -1)"
		export ETL_ENGINE_ICEBERG_JAR
	fi
	if [ -n "$ETL_ENGINE_ICEBERG_JAR" ]; then
		echo "   Iceberg runtime: $ETL_ENGINE_ICEBERG_JAR"
	else
		unset ETL_ENGINE_ICEBERG_JAR
		echo "   NO ICEBERG RUNTIME (set ETL_ENGINE_ICEBERG_JAR or build pyspark/.jars/ with pyspark/setup/build-iceberg-spark42.sh):"
		echo "   the differential reads Iceberg inputs as Parquet and SKIPS the merge documents (scd2, cdc, append, overwrite-filter)"
	fi
	# The Artio reveal jar for this Spark (contract 1.12 `reveal` and the SQL
	# functions run on the JVM), built with the Spark distribution's own Scala
	# compiler. The reveal tests run through it.
	echo "== reveal jar"
	java_home=$(PYTHONPATH=pyspark/engine/src "$py" -c 'import os; from etl_engine.spark_env import configure_environment; configure_environment(); print(os.environ.get("JAVA_HOME", ""))')
	JAVA_HOME="$java_home" sh jvm/reveal/build.sh "$("$py" -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"
	(cd pyspark && .venv/bin/python -m pytest)
	echo "== engine differential (artio-etl against the PySpark engine, row for row)"
	"$py" scripts/engine_diff.py --work "$(mktemp -d)" --rows 100000
else
	echo "   SKIPPED: pyspark/.venv with Spark importable and a JDK are required (pyspark/README.md, Local development); the PySpark tests and the differential run were not run"
fi

if [ -d ui/node_modules ]; then
	echo "== ui"
	npm test --prefix ui
	npm run build --prefix ui
else
	echo "== ui  SKIPPED: ui/node_modules is absent (npm ci --prefix ui)"
fi

cat <<'GAPS'

== passed. what this gate does not cover:

  - The ODBC build flavour (-tags odbcsql: DB2, Teradata) beyond vet, and
    never against a DB2 or Teradata. Its connection-string and quoting
    logic is unit tested in the default build.
  - The live databases. Every source adapter is tested against fixtures and
    the Iceberg paths against a real catalog in a temp warehouse, but no
    Postgres, MySQL, SQL Server, Snowflake or Databricks is reached from here.
    docs/CONFORMANCE.md is how those are run.
  - The PySpark engine's Delta writes and Cobrix reads. Its Iceberg writes and
    SCD2/CDC merges are compared with artio-etl's only when the unreleased
    Spark 4.2 Iceberg runtime is present (ETL_ENGINE_ICEBERG_JAR or
    pyspark/.jars/); without it the differential reads an Iceberg table through
    its Parquet data files, captures the PySpark target to Parquet and skips the
    merge documents, as the step says when it runs. When
    pyspark/.venv or a JDK is missing the whole PySpark step is skipped.
  - A live Spark. The cross-engine comparison IS gated, against answers a real
    Spark 4.2.0 gave for testdata/conformance/cases.json; what is not gated is
    that those pinned answers are still what Spark says. Re-pin them with
    scripts/refresh_conformance.sh after a Spark upgrade or a change to the
    case list. Known divergences are pinned beside them, and the gate fails
    both when a new one appears and when a listed one is silently fixed.
  - The cloud catalogs. Glue, BigLake and Unity are declared in the loader's
    capability table and checked against a live catalog only when one is
    named; nothing here reaches them.
  - Fuzzing beyond its seed corpus. `go test` replays the corpus and finds
    what it already found; new inputs need `go test -run xxx -fuzz Fuzz...`
    and time.
  - Throughput. Nothing here fails when the engine gets slower.
  - With ARTIO_CHECK_SHORT=1 (CI does), the race detector over the scale
    tests: a million groups of extended aggregates, the window functions at
    40,000 rows and the join linearity tests. Each still runs, without
    -race, in the scale-test and performance-floor steps; run the gate
    without ARTIO_CHECK_SHORT for all of them under -race.
  - The UI end to end. vitest covers the components; the Playwright pass over
    a real run is manual.
GAPS
