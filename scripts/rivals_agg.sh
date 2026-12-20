#!/bin/sh
# The grouped-aggregate benchmark through every engine on this machine, timed
# the same way rivals_bench.sh times the join.
#
#   sh scripts/rivals_agg.sh [rows] [groups] [threads]
#
# Each engine is its own process under /usr/bin/time. The `check` column (the
# grand total of sum(amount)) must agree across engines or the row is not a
# comparison. The operator column is reported as join_ms by every script so the
# parsing below is shared with the join benchmark; in the TSV it is agg_ms.
set -eu
ROWS=${1:-10000000}
NGROUPS=${2:-1000}
THREADS=${3:-$(sysctl -n hw.ncpu 2>/dev/null || nproc)}
HERE=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
PY=$HERE/.bench-venv/bin/python
OUT=${RIVALS_OUT:-$HERE/docs/rivals-agg-$(date +%Y%m%d).tsv}

if [ "$(uname)" = Darwin ]; then
	timeit() { /usr/bin/time -l "$@" 2>&1; }
	rss() { awk '/maximum resident set size/ {printf "%d", $1/1048576}'; }
else
	timeit() { /usr/bin/time -v "$@" 2>&1; }
	rss() { awk -F: '/Maximum resident set size/ {printf "%d", $2/1024}'; }
fi

run() {
	name=$1; shift
	log=$(timeit "$@") || true
	line=$(printf '%s\n' "$log" | grep -E "^(engine=|rows=)" | tail -1)
	peak=$(printf '%s\n' "$log" | rss)
	out=$(printf '%s' "$line" | sed -n 's/.*out=\([-0-9]*\).*/\1/p')
	check=$(printf '%s' "$line" | sed -n 's/.*check=\([-0-9]*\).*/\1/p')
	agg=$(printf '%s' "$line" | sed -n 's/.*join_ms=\([0-9]*\).*/\1/p')
	[ -n "$agg" ] || agg=$(printf '%s' "$line" | sed -n 's/.*agg_ms=\([0-9]*\).*/\1/p')
	total=$(printf '%s' "$line" | sed -n 's/.*total_ms=\([0-9]*\).*/\1/p')
	printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$(date -u +%FT%TZ)" "$name" "$ROWS" "$NGROUPS" "$THREADS" "${out:-?}" "${check:-?}" "${agg:-?}" "${total:-?}" "${peak:-?}" | tee -a "$OUT"
	[ -n "$line" ] || printf '  (%s printed no result line; last output: %s)\n' "$name" "$(printf '%s\n' "$log" | tail -1)"
}

[ -s "$OUT" ] || printf 'utc\tengine\trows\tgroups\tthreads\tout\tcheck\tagg_ms\ttotal_ms\tpeak_mib\n' > "$OUT"
printf 'rows=%s groups=%s threads=%s -> %s\n' "$ROWS" "$NGROUPS" "$THREADS" "$OUT"
printf 'engine\trows\tgroups\tthreads\tout\tcheck\tagg_ms\ttotal_ms\tpeak_mib\n' | sed 's/^/        /'

cd "$HERE"
go build -o /tmp/aggbench ./cmd/aggbench
run go      /tmp/aggbench -rows "$ROWS" -groups "$NGROUPS" -workers "$THREADS"
run duckdb  "$PY" scripts/duckdb_aggbench.py --rows "$ROWS" --groups "$NGROUPS" --threads "$THREADS"
run polars  "$PY" scripts/polars_aggbench.py --rows "$ROWS" --groups "$NGROUPS" --threads "$THREADS"
run polars-streaming "$PY" scripts/polars_aggbench.py --rows "$ROWS" --groups "$NGROUPS" --threads "$THREADS" --streaming
