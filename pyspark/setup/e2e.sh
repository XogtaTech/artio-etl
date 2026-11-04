#!/usr/bin/env bash
#
# End-to-end check (blueprint row 32).
#
# Walks the lifecycle a user walks — validate, plan, dry-run, serve, save
# through the API, run, ingest the manifest — and fails on the first step that
# does not behave. Each step asserts an observable outcome rather than an exit
# code alone, because a command that exits 0 having done nothing is exactly the
# failure this is meant to catch.
#
# Runs in the container (`entrypoint e2e`) or on a configured host:
#
#   source setup/engine.env && bash setup/e2e.sh

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"   # pyspark/
REPO="$(cd "$ROOT/.." && pwd)"
PYTHON="${ETL_ENGINE_PYTHON_BIN:-python3}"
WORK="$(mktemp -d)"
API_PORT="${API_PORT:-8000}"
API="http://127.0.0.1:${API_PORT}"
TOKEN="${CONTROL_PLANE_ENGINE_TOKEN:-e2e-engine-token}"
API_PID=""

step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pass() { printf '   \033[32m✓\033[0m %s\n' "$*"; }
fail() { printf '   \033[31m✗\033[0m %s\n' "$*" >&2; exit 1; }

cleanup() {
  [[ -n "$API_PID" ]] && kill "$API_PID" 2>/dev/null || true
  rm -rf "$WORK"
}
trap cleanup EXIT

cd "$REPO"
export PYTHONPATH="${PYTHONPATH:-$ROOT/engine/src:$REPO/services/api/src}"

# --- 1. the environment ------------------------------------------------------

step "environment"
"$PYTHON" pyspark/setup/doctor.py >/dev/null || fail "doctor reported a required check failing"
pass "doctor: every required check passes"

# --- 2. the contracts --------------------------------------------------------

step "validate and plan"
for pipeline in examples/*.pipeline.json; do
  "$PYTHON" -m etl_engine.main validate --file "$pipeline" >/dev/null \
    || fail "$pipeline did not validate"
done
pass "every example validates"

"$PYTHON" -m etl_engine.main plan --file examples/customer_dim_load.pipeline.json --json \
  > "$WORK/plan.json" || fail "plan failed"
"$PYTHON" - "$WORK/plan.json" <<'PY' || fail "the plan is not the expected shape"
import json, sys
plan = json.load(open(sys.argv[1]))
assert plan["pipeline"] == "customer_dim_load", plan["pipeline"]
assert [node["name"] for node in plan["nodes"]][-1] == "df_cust_acct"
PY
pass "plan orders the graph and names its nodes"

# --- 3. analysis against fixtures -------------------------------------------

step "dry run"
"$PYTHON" -m etl_engine.main dry-run \
  --file examples/customer_dim_load.pipeline.json \
  --fixtures examples/fixtures/customer_dim_load \
  --json > "$WORK/dry-run.json" 2>>"$WORK/spark.log" || fail "dry run failed (see $WORK/spark.log)"
"$PYTHON" - "$WORK/dry-run.json" <<'PY' || fail "the dry run proved nothing"
import json, sys
report = json.load(open(sys.argv[1]))
assert report["status"] == "succeeded", report["status"]
assert report["targets"], "no target was analysed"
PY
pass "dry run resolves, analyses and reports its targets"

# --- 4. the control plane ----------------------------------------------------

step "control plane"
CONTROL_PLANE_ENGINE_TOKEN="$TOKEN" "$PYTHON" -m control_plane.main --port "$API_PORT" \
  > "$WORK/api.log" 2>&1 &
API_PID=$!

for _ in $(seq 1 40); do
  curl -sf "$API/health" >/dev/null 2>&1 && break
  sleep 0.5
done
curl -sf "$API/health" >/dev/null || fail "the API never became healthy (see $WORK/api.log)"
pass "health responds"

curl -sf "$API/v1/pipelines" > "$WORK/pipelines.json" || fail "listing pipelines failed"
"$PYTHON" - "$WORK/pipelines.json" <<'PY' || fail "the API served no pipelines"
import json, sys
listing = json.load(open(sys.argv[1]))
assert len(listing) >= 2, listing
PY
pass "pipelines are listed"

# A save with the current SHA commits; the same save again must be refused.
"$PYTHON" - "$API" <<'PY' || fail "optimistic concurrency did not hold"
import json, sys, urllib.request

api = sys.argv[1]


def call(method, path, payload=None):
    request = urllib.request.Request(
        api + path, method=method,
        data=json.dumps(payload).encode() if payload is not None else None,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as failure:
        return failure.code, json.loads(failure.read())


status, fetched = call("GET", "/v1/pipelines/customer_dim_load.pipeline.json")
assert status == 200, (status, fetched)

document = fetched["document"]
document["pipeline"]["description"] = "edited by the end-to-end check"
body = {"document": document, "expectedCommitSha": fetched["commitSha"]}

status, saved = call("PUT", "/v1/pipelines/customer_dim_load.pipeline.json", body)
assert status == 200, (status, saved)
assert saved["commitSha"] != fetched["commitSha"]

status, conflict = call("PUT", "/v1/pipelines/customer_dim_load.pipeline.json", body)
assert status == 409, (status, conflict)
assert conflict["currentCommitSha"] == saved["commitSha"], conflict

# An invalid document is refused whatever the SHA says.
document["pipeline"]["joins"][0]["left"] = "df_missing"
status, refused = call(
    "PUT", "/v1/pipelines/customer_dim_load.pipeline.json",
    {"document": document, "expectedCommitSha": saved["commitSha"]},
)
assert status == 422, (status, refused)
assert refused["errors"][0]["code"] == "JOIN_REFERENCE_NOT_FOUND", refused
PY
pass "save commits, a stale save is refused, an invalid one is rejected"

# Connections keep their secrets.
curl -sf -X POST "$API/v1/connections" -H 'Content-Type: application/json' -d '{
  "name": "e2e_source", "kind": "file", "url": "s3a://landing/e2e",
  "properties": {"password": "hunter2"}
}' >/dev/null || fail "creating a connection failed"
curl -sf "$API/v1/connections" | grep -q hunter2 && fail "a secret escaped through the API"
pass "connections never return their credentials"

# --- 5. a real run -----------------------------------------------------------

step "run"
(cd "$WORK" && "$PYTHON" - "$WORK" 2>>"$WORK/spark.log" <<'STAGE') || fail "could not stage the run fixture"
import json, os, sys
from etl_engine.spark_env import configure_environment

work = sys.argv[1]
configure_environment()
from pyspark.sql import SparkSession

# A Hive-backed dimension gives the run a real target to merge into. The
# rewrite strategy works on it; MERGE INTO would need a format with row-level
# writes (ADR 0004), which is exactly the portability this proves.
session = (
    SparkSession.builder.master("local[1]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.warehouse.dir", os.path.join(work, "warehouse"))
    .enableHiveSupport()
    .getOrCreate()
)
session.sparkContext.setLogLevel("ERROR")
session.sql("CREATE DATABASE IF NOT EXISTS gold")
session.createDataFrame(
    [(1, "ADA@EXAMPLE.COM", "2026-07-01", None, True), (2, "BO@EXAMPLE.COM", "2026-07-01", None, True)],
    "cust_id bigint, email string, updated_dt string, effective_to string, is_current boolean",
).write.mode("overwrite").format("parquet").saveAsTable("gold.customer_dim")

session.createDataFrame(
    [(1, "ada.new@example.com", "2026-07-31"), (2, "bo@example.com", "2026-07-31")],
    "cust_id bigint, email string, updated_dt string",
).write.mode("overwrite").parquet(os.path.join(work, "data", "customers"))
session.stop()

json.dump(
    {"connections": {"lake": {"url": os.path.join(work, "data")}}},
    open(os.path.join(work, "connections.json"), "w"),
)
json.dump({
    "version": "1.0",
    "pipeline": {
        "name": "e2e_smoke",
        "blocks": [{
            "name": "df_customers",
            "source": {"kind": "file", "connection": "lake", "format": "parquet", "path": "customers"},
            "columns": [
                {"name": "cust_id", "type": "bigint", "keep": True},
                {"name": "email", "type": "string", "keep": True, "transform": {"fn": "upper"}},
                {"name": "updated_dt", "type": "string", "keep": True},
            ],
        }],
        "targets": [{
            "block": "df_customers", "format": "iceberg", "catalog": "spark_catalog",
            "table": "gold.customer_dim",
            "load": {
                "mode": "scd2", "keys": ["cust_id"], "trackedColumns": ["email"],
                "effectiveFrom": "updated_dt",
            },
        }],
    },
}, open(os.path.join(work, "pipeline.json"), "w"))
STAGE

(cd "$WORK" && "$PYTHON" -m etl_engine.main run \
  --file "$WORK/pipeline.json" \
  --connections-file "$WORK/connections.json" \
  --manifest-dir "$WORK/manifests" \
  --master 'local[1]' \
  --merge-strategy rewrite \
  --conf spark.sql.catalogImplementation=hive \
  --conf "spark.sql.warehouse.dir=$WORK/warehouse" > "$WORK/run.log" 2>&1) \
  || fail "the run failed (see $WORK/run.log)"

"$PYTHON" - "$WORK/manifests" "$REPO/schemas/run-manifest.schema.json" <<'MANIFEST' || fail "the run manifest is wrong"
import glob, json, sys
from jsonschema import Draft202012Validator

manifests = glob.glob(sys.argv[1] + "/*.json")
assert len(manifests) == 1, manifests
manifest = json.load(open(manifests[0]))
errors = list(Draft202012Validator(json.load(open(sys.argv[2]))).iter_errors(manifest))
assert not errors, errors[0].message
assert manifest["status"] == "succeeded", manifest
assert [(stage["name"], stage["status"]) for stage in manifest["stages"]] == [
    ("df_customers", "succeeded"),
    ("df_customers -> gold.customer_dim", "succeeded"),
], manifest["stages"]
MANIFEST
pass "the run reads, transforms, writes, and records a schema-valid manifest"

# The dimension itself: the changed key closed and re-versioned, the unchanged
# one left alone. This is the assertion a green exit code cannot make.
(cd "$WORK" && "$PYTHON" - "$WORK" 2>>"$WORK/spark.log" <<'DIMENSION') || fail "the dimension is not what SCD2 should have produced"
import os, sys
from etl_engine.spark_env import configure_environment

work = sys.argv[1]
configure_environment()
from pyspark.sql import SparkSession

session = (
    SparkSession.builder.master("local[1]")
    .config("spark.ui.enabled", "false")
    .config("spark.sql.warehouse.dir", os.path.join(work, "warehouse"))
    .enableHiveSupport()
    .getOrCreate()
)
session.sparkContext.setLogLevel("ERROR")
rows = {
    (row.cust_id, row.email): (row.effective_to, row.is_current)
    for row in session.table("gold.customer_dim").collect()
}
session.stop()

assert rows[(1, "ADA@EXAMPLE.COM")] == ("2026-07-31", False), rows      # closed
assert rows[(1, "ADA.NEW@EXAMPLE.COM")] == (None, True), rows           # new version
assert rows[(2, "BO@EXAMPLE.COM")] == (None, True), rows                # untouched
assert len(rows) == 3, rows
DIMENSION
pass "SCD2 closed the changed key, versioned it, and left the rest alone"

# --- 6. manifest ingestion ---------------------------------------------------

step "manifest ingestion"
manifest_file="$(ls "$WORK"/manifests/*.json | head -1)"
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$API/v1/runs" \
  -H 'Content-Type: application/json' -d @"$manifest_file")
[[ "$code" == "401" ]] || fail "unauthenticated ingestion returned $code, expected 401"
pass "ingestion without the engine token is refused"

code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$API/v1/runs" \
  -H 'Content-Type: application/json' -H "Authorization: Bearer $TOKEN" -d @"$manifest_file")
[[ "$code" == "201" ]] || fail "authenticated ingestion returned $code, expected 201"
curl -sf "$API/v1/runs" | grep -q '"runId"' || fail "the ingested run is not served back"
pass "the engine's manifest is ingested and served"

printf '\n\033[32mend-to-end check passed\033[0m\n'
