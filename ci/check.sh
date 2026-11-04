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

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

echo "== environment"
# What this run was gated against, recorded in the log rather than assumed.
sh ci/environment.sh

echo "== gofmt"
unformatted=$(gofmt -l . | grep -vE 'vendor/|third_party/' || true)
if [ -n "$unformatted" ]; then
	echo "gofmt would rewrite:" >&2
	echo "$unformatted" >&2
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

echo "== test"
go test ./... -race -count=1 -timeout=900s

echo "== performance floors"
# Run verbosely and without -race, for two different reasons. Verbosely because
# the ratios are the record: the floors catch a change of shape and not a
# uniform slowdown, so the numbers have to be readable by somebody comparing
# releases even on the runs that pass. Without -race because the detector's
# overhead is not uniform across input sizes, which is exactly the axis being
# measured — it would be timing the detector.
go test ./internal/joins/ -run 'StaysLinear' -count=1 -v | grep -E 'ratio|--- (PASS|FAIL|SKIP)'


echo "== pyspark engine"
# The PySpark engine reads the same schema (pyspark/README.md). Its tests and the
# differential run need a venv with Spark importable and a JDK; a machine
# without them says so and goes on, as the ODBC vet does.
py=pyspark/.venv/bin/python
spark_ready=""
if [ -x "$py" ] && PYTHONPATH=pyspark/engine/src "$py" -c '
import sys
import pyspark
from etl_engine.spark_env import configure_environment
sys.exit(0 if configure_environment() else 1)' >/dev/null 2>&1; then
	spark_ready=1
fi
if [ -n "$spark_ready" ]; then
	(cd pyspark && .venv/bin/python -m pytest)
	echo "== engine differential (snook-etl against the PySpark engine, row for row)"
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
  - The PySpark engine's Iceberg and Delta writes, SCD2 and CDC merges, and
    Cobrix reads: no Iceberg runtime exists for Spark 4.2 here, so the
    differential run reads an Iceberg table through its Parquet data files and
    captures the PySpark target to Parquet. Governance evidence is skipped
    where the private xogtatech-governance-bindings package is absent. When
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
  - The UI end to end. vitest covers the components; the Playwright pass over
    a real run is manual.
GAPS
