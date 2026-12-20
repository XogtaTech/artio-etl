#!/bin/sh
# The join benchmark through every engine on this machine, timed the same way.
#
#   sh scripts/rivals_bench.sh [rows] [threads] [sink] [cols]
#
# cols widens the left side with payload columns (every sixth a string), the
# width axis MEMORY.md measured against Spark; the default 3 is the narrow
# join.
#
# Each engine runs as its own process under /usr/bin/time, so wall clock and
# peak resident memory are the operating system's numbers for the whole
# process, not each engine's opinion of itself. The engines' own lines (session,
# generation, join) are kept beside them because they say where the time went.
#
# Engines: the Go engine (cmd/joinbench), DuckDB and Polars from .bench-venv,
# and PySpark when the etl-engine virtualenv exists. Same rows, same ratio,
# same null fraction, same join, same thread count. The `out` column must agree
# across engines (0.95n) or the row is not a comparison.
set -eu
ROWS=${1:-10000000}
THREADS=${2:-$(sysctl -n hw.ncpu 2>/dev/null || nproc)}
SINK=${3:-produce}
COLS=${4:-3}
HERE=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
PY=$HERE/.bench-venv/bin/python
ETL_ENGINE=${ETL_ENGINE:-$HERE/../etl-engine}  # a checkout of etl-engine
SPARK_PY=$ETL_ENGINE/.venv/bin/python
OUT=${RIVALS_OUT:-$HERE/docs/rivals-$(date +%Y%m%d).tsv}

if [ "$(uname)" = Darwin ]; then
	# -l prints "maximum resident set size" in bytes.
	timeit() { /usr/bin/time -l "$@" 2>&1; }
	rss() { awk '/maximum resident set size/ {printf "%d", $1/1048576}'; }
	wall() { awk '/real/ {print $1*1000}'; }
else
	timeit() { /usr/bin/time -v "$@" 2>&1; }
	rss() { awk -F: '/Maximum resident set size/ {printf "%d", $2/1024}'; }
	wall() { awk -F: '/Elapsed \(wall clock\)/ {split($NF,a,"."); split($(NF-1),m,":"); print (m[1]*60+a[1])*1000}'; }
fi

run() {
	name=$1; shift
	log=$(timeit "$@") || true
	line=$(printf '%s\n' "$log" | grep -E "^(engine=|rows_left=)" | tail -1)
	peak=$(printf '%s\n' "$log" | rss)
	w=$(printf '%s\n' "$log" | wall)
	out=$(printf '%s' "$line" | sed -n 's/.*out=\([-0-9]*\).*/\1/p')
	join=$(printf '%s' "$line" | sed -n 's/.*join_ms=\([0-9]*\).*/\1/p')
	total=$(printf '%s' "$line" | sed -n 's/.*total_ms=\([0-9]*\).*/\1/p')
	printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$(date -u +%FT%TZ)" "$name" "$ROWS" "$THREADS" "${out:-?}" "${join:-?}" "${total:-${w:-?}}" "${peak:-?}" "$SINK/$COLS" | tee -a "$OUT"
	[ -n "$line" ] || printf '  (%s printed no result line; last output: %s)\n' "$name" "$(printf '%s\n' "$log" | tail -1)"
}

[ -s "$OUT" ] || printf 'utc\tengine\trows\tthreads\tout\tjoin_ms\ttotal_ms\tpeak_mib\tsink\n' > "$OUT"
printf 'rows=%s threads=%s sink=%s cols=%s -> %s\n' "$ROWS" "$THREADS" "$SINK" "$COLS" "$OUT"
printf 'engine\trows\tthreads\tout\tjoin_ms\ttotal_ms\tpeak_mib\tsink\n' | sed 's/^/        /'

cd "$HERE"
go build -o /tmp/joinbench ./cmd/joinbench
run go      /tmp/joinbench -rows "$ROWS" -workers "$THREADS" -cols "$COLS"
run duckdb  "$PY" scripts/duckdb_joinbench.py --rows "$ROWS" --threads "$THREADS" --sink "$SINK" --cols "$COLS"
run polars  "$PY" scripts/polars_joinbench.py --rows "$ROWS" --threads "$THREADS" --sink "$SINK" --cols "$COLS"
run polars-streaming "$PY" scripts/polars_joinbench.py --rows "$ROWS" --threads "$THREADS" --sink "$SINK" --cols "$COLS" --streaming
if [ -x "$SPARK_PY" ]; then
	spark_sink=count; [ "$SINK" = produce ] && spark_sink=noop
	run spark PYTHONPATH="$ETL_ENGINE/engine/src" "$SPARK_PY" scripts/spark_joinbench.py --rows "$ROWS" --master "local[$THREADS]" --sink "$spark_sink"
else
	printf '  spark: skipped (%s not present)\n' "$SPARK_PY"
fi
