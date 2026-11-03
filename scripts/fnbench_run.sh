#!/bin/sh
# Runs the fourth round's measurement: every shape, one process per engine and
# shape so the peak RSS is per shape, four runs each (the first is the warm-up
# the reporting step discards). Go runs with 4 writers and with 1, DuckDB and
# Polars with 12 threads. Needs the lake: generate it first with
#
#   SNOOK_GAPS_ROWS=5000000 SNOOK_GAPS_DIR=/tmp/gaps-fn SNOOK_GAPS_SHAPES=explode_agg \
#     go test ./internal/runner/ -run GapsFunction -count=1
#
# usage: scripts/fnbench_run.sh /tmp/gaps-fn [scratch-dir]
set -eu
DIR=${1:?data directory}
SCRATCH=${2:-${TMPDIR:-/tmp}}
REPS=${REPS:-4}
SHAPES=${SHAPES:-scalar_wide scalar_extra filter_heavy window_wide aggregate_wide explode_agg join_window_agg everything}
PY=.bench-venv/bin/python
ROWS=$($PY -c "import duckdb,glob;print(duckdb.connect().execute('select count(*) from read_parquet('+repr(glob.glob('$DIR/lake/**/events/**/*.parquet',recursive=True))+')').fetchone()[0])")
BIN=$SCRATCH/runner.test
go test -c -o "$BIN" ./internal/runner/
rss() { awk '/maximum resident set size/ {print $1}' "$1"; }

for shape in $SHAPES; do
  for w in 4 1; do
    SNOOK_GAPS_ROWS=$ROWS SNOOK_GAPS_DIR=$DIR SNOOK_GAPS_REUSE=1 SNOOK_GAPS_WRITERS=$w SNOOK_GAPS_REPS=$REPS SNOOK_GAPS_SHAPES=$shape \
      /usr/bin/time -l "$BIN" -test.run GapsFunction -test.timeout 60m > "$SCRATCH/go-$shape-$w.out" 2> "$SCRATCH/go-$shape-$w.time"
    printf '%s\tgo%sw\t%s\n' "$shape" "$w" "$(rss "$SCRATCH/go-$shape-$w.time")" >> "$DIR/fn-rss.tsv"
    echo "go $w writers $shape done"
  done
  /usr/bin/time -l $PY scripts/duckdb_fnbench.py --dir "$DIR" --threads 12 --reps "$REPS" --shapes "$shape" > "$SCRATCH/duck-$shape.out" 2> "$SCRATCH/duck-$shape.time"
  printf '%s\tduckdb\t%s\n' "$shape" "$(rss "$SCRATCH/duck-$shape.time")" >> "$DIR/fn-rss.tsv"
  case "$shape" in scalar_extra|everything) ;; *)
    /usr/bin/time -l $PY scripts/polars_fnbench.py --dir "$DIR" --threads 12 --reps "$REPS" --shapes "$shape" > "$SCRATCH/polars-$shape.out" 2> "$SCRATCH/polars-$shape.time"
    printf '%s\tpolars\t%s\n' "$shape" "$(rss "$SCRATCH/polars-$shape.time")" >> "$DIR/fn-rss.tsv"
  esac
  echo "$shape done"
done
