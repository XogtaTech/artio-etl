#!/usr/bin/env python3
"""Run every test pipeline against a live database and verify its outputs.

The database is seeded first (testdata/pipelines/fixtures.sql). Each pipeline
document is validated and executed through artio-etl; row counts on every target
are compared against expectations.json, which carries the answer key from the
manual testing guide plus the derived counts for the newer pipelines.

Usage:
    go build -o ./artio-etl ./cmd/artio-etl
    python3 scripts/run_pipelines.py --artio-etl ./artio-etl \
        --connections testdata/pipelines/connections.json \
        --warehouse /tmp/pipeline-test-wh \
        --param run_mode=full
"""
import argparse
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DOCS = os.path.join(HERE, "..", "testdata", "pipelines")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--artio-etl", default="./artio-etl")
    ap.add_argument("--connections", required=True)
    ap.add_argument("--warehouse", required=True)
    ap.add_argument("--param", action="append", default=[],
                    help="run parameter as name=value; repeatable")
    args = ap.parse_args()

    expectations = json.load(open(os.path.join(DOCS, "expectations.json")))

    params = []
    for p in args.param:
        name, _, value = p.partition("=")
        params += ["--param", f"{name}={value}"]

    passed = failed = 0
    docs = sorted(f for f in os.listdir(DOCS) if f.endswith(".pipeline.json"))
    for doc in docs:
        name = doc[: -len(".pipeline.json")]
        exp = expectations.get(name)
        if exp is None:
            continue

        # Validate first: a capability refusal there is an answer, not a run.
        v = subprocess.run([args.artio_etl, "validate", "--file",
                            os.path.join(DOCS, doc)],
                           capture_output=True, text=True)
        if v.returncode != 0:
            print(f"FAIL {name}: validate refused\n         {v.stderr.strip()}")
            failed += 1
            continue

        cmd = [args.artio_etl, "run", "--file", os.path.join(DOCS, doc),
               "--connections-file", args.connections,
               "--warehouse", args.warehouse,
               "--format", "parquet"] + params
        r = subprocess.run(cmd, capture_output=True, text=True)
        try:
            res = json.loads(r.stdout)
        except json.JSONDecodeError:
            print(f"FAIL {name}: no result JSON\n         {r.stderr.strip()[:200]}")
            failed += 1
            continue

        problems = []
        ok = res.get("status") == "succeeded"
        if not ok:
            failure = res.get("error") or {}
            problems.append(f"status={res.get('status')} ({failure.get('code')}: "
                            f"{failure.get('message', '')[:100]})")

        written = {w["table"]: w["rowCount"]
                   for w in (res.get("targets") or [])}
        dead = res.get("deadLetter") or []
        skipped = set(res.get("skipped") or [])

        if ok:
            # Output comparisons only make sense for a finished run; a failed
            # run's problem is its typed error above.
            for table, want in exp.get("targets", {}).items():
                got = written.get(table)
                if got != want:
                    problems.append(f"{table}: {got} rows, want {want}")
            wantDL = sum(exp.get("deadLetter", {}).values())
            gotDL = sum(w["rowCount"] for w in dead)
            if gotDL != wantDL:
                problems.append(f"dead-letter: {gotDL} rows, want {wantDL}")
            for t in exp.get("skippedTargets", []):
                if t not in skipped:
                    problems.append(f"expected target {t} to be skipped")

        if problems:
            failed += 1
            print(f"FAIL {name}")
            for p in problems:
                print(f"       {p}")
        else:
            passed += 1
            detail = ", ".join(f"{t}={n}" for t, n in sorted(written.items()))
            print(f"PASS {name}  ({detail or 'no targets'})")

    print(f"\npipelines: pass={passed} fail={failed}")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
