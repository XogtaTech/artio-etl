#!/bin/sh
# The fifth round, end to end (docs/COMPARISON-20261104.md): five-million-row
# shapes through the Go engine, the PySpark engine on Spark 4.2, DuckDB and
# Polars, with a correctness gate per shape before its outputs are deleted.
#
#   scripts/rivals5m_run.sh prep            # inputs, jars, the Postgres container
#   scripts/rivals5m_run.sh run             # every shape, sequentially
#   SHAPES="scalar_wide quality_gate" scripts/rivals5m_run.sh run
#   scripts/rivals5m_run.sh run --artio-extract /path/to/artio-extract   # adds the EBCDIC extract+engine pipeline
#                                                                       # (or ARTIO_EXTRACT=/path); without it that
#                                                                       # stage is skipped with a message
#   scripts/rivals5m_run.sh profile <shape> # a CPU-profiled Go run (pprof top printed)
#   scripts/rivals5m_run.sh clean           # remove the container and volume by name
#
# One process per (shape, engine): /usr/bin/time -l gives the process's peak RSS
# (for Spark the JVM's, sampled by scripts/spark_fnbench.py, which time -l cannot
# see), and every process runs REPS times, the first being the warm-up. Nothing
# runs in parallel; keep the machine otherwise idle. Docker is reached through
# the colima socket and only the container and volume named below are touched.
set -eu
cd "$(dirname "$0")/.."
REPO=$PWD
ROOT=${ROOT:-/tmp/rivals5m}
SCRATCH=${SCRATCH:-$ROOT/bin}
RES=${RES:-$ROOT/results}
REPS=${REPS:-4}
ROWS=${ROWS:-5000000}
PY=$REPO/.bench-venv/bin/python
SPY=$REPO/pyspark/.venv/bin/python
DOCS=$REPO/bench/rivals5m/docs
CONN=$REPO/bench/rivals5m/connections.json
MFC_SRC=${MFC_SRC:-$REPO/../mainframeconv}
PGNAME=rivals5m-pg
PGVOL=rivals5m-pgdata
export DOCKER_HOST=${DOCKER_HOST:-unix://$HOME/.colima/default/docker.sock}
SHAPES=${SHAPES:-scalar_wide scalar_extra filter_heavy window_wide aggregate_wide explode_agg join_window_agg everything quality_gate ebcdic_ingest postgres_ingest postgres_join_agg scd2_merge}
ARTIO_EXTRACT=${ARTIO_EXTRACT:-}
SHUFFLE=${SHUFFLE:-24}
DRIVER_MEM=${DRIVER_MEM:-12g}
mkdir -p "$SCRATCH" "$RES" "$ROOT/out"

rss() { awk '/maximum resident set size/ {print $1}' "$1"; }
wall() { awk '/ real / {print $1*1000}' "$1"; }

jars() {
  J=$REPO/pyspark/.jars
  ICE=$(ls "$J"/iceberg-spark-runtime-4.2_2.13-*.jar | head -1)
  echo "$ICE,$(ls "$J"/r5m/*.jar | paste -sd, -)"
}

prep() {
  go build -o "$SCRATCH/artio-etl" ./cmd/artio-etl
  go build -o "$SCRATCH/ebcdicgen" ./cmd/ebcdicgen
  go test -c -o "$SCRATCH/runner.test" ./internal/runner/
  [ -x "$SCRATCH/mainframeconv" ] || (cd "$MFC_SRC" && go build -o "$SCRATCH/mainframeconv" ./cmd/mainframeconv)
  # Cobrix (EBCDIC), the Postgres JDBC driver and their dependencies, next to the Iceberg 4.2 runtime.
  mkdir -p pyspark/.jars/r5m
  for u in za/co/absa/cobrix/spark-cobol_2.13/2.11.2/spark-cobol_2.13-2.11.2.jar \
           za/co/absa/cobrix/cobol-parser_2.13/2.11.2/cobol-parser_2.13-2.11.2.jar \
           org/antlr/antlr4-runtime/4.13.2/antlr4-runtime-4.13.2.jar \
           org/scala-lang/modules/scala-collection-compat_2.13/2.7.0/scala-collection-compat_2.13-2.7.0.jar \
           org/postgresql/postgresql/42.7.14/postgresql-42.7.14.jar; do
    f=pyspark/.jars/r5m/$(basename "$u")
    [ -f "$f" ] || curl -sfL -o "$f" "https://repo1.maven.org/maven2/$u"
  done
  # the events/customers lake of the fourth round, 5M events and 250k customers
  [ -d "$ROOT/lake" ] || ARTIO_GAPS_ROWS=$ROWS ARTIO_GAPS_DIR=$ROOT ARTIO_GAPS_SHAPES=none \
    go test ./internal/runner/ -run TestGapsFunctionShapes -count=1
  [ -d "$ROOT/lake-scd2" ] || R5M_GEN=scd2 R5M_DIR=$ROOT/lake-scd2 R5M_ROWS=$ROWS go test ./internal/runner/ -run TestRivals5mData -count=1
  mkdir -p "$ROOT/ebcdic" "$ROOT/decoded"
  [ -f "$ROOT/ebcdic/txn.dat" ] || "$SCRATCH/ebcdicgen" -rows $ROWS -out "$ROOT/ebcdic/txn.dat" -copybook bench/rivals5m/layouts/txn.cpy
  if ! docker ps --format '{{.Names}}' | grep -qx "$PGNAME"; then
    docker volume create $PGVOL >/dev/null
    docker run -d --name $PGNAME --shm-size=2g -e POSTGRES_PASSWORD=bench -e POSTGRES_USER=bench -e POSTGRES_DB=bench \
      -p 54329:5432 -v $PGVOL:/var/lib/postgresql/data postgres:16 \
      -c shared_buffers=1GB -c max_wal_size=8GB -c checkpoint_timeout=30min -c synchronous_commit=off >/dev/null
    sleep 8
    R5M_GEN=pg R5M_PG=postgres://bench:bench@localhost:54329/bench R5M_ROWS=$ROWS go test ./internal/runner/ -run TestRivals5mData -count=1
  fi
}

clean() {
  docker rm -f $PGNAME >/dev/null 2>&1 || true
  docker volume rm $PGVOL >/dev/null 2>&1 || true
}

# go <shape> <label> <docs,comma> <lake> [readers]
go_run() {
  shape=$1; label=$2; docs=$3; lake=$4; readers=${5:-0}
  rm -rf "$ROOT/out/go"
  R5M_NAME=$shape R5M_DOCS=$docs R5M_LAKE=$lake R5M_OUT=$ROOT/out/go R5M_CONN=$CONN R5M_ENGINE=$label \
    R5M_TSV=$RES/go.tsv R5M_REPS=$REPS R5M_WRITERS=4 R5M_READERS=$readers \
    /usr/bin/time -l "$SCRATCH/runner.test" -test.run Rivals5mRun -test.timeout 60m > "$RES/log-$shape-$label.out" 2> "$RES/log-$shape-$label.time"
  printf '%s\t%s\t%s\n' "$shape" "$label" "$(rss "$RES/log-$shape-$label.time")" >> "$RES/rss.tsv"
  echo "go $label $shape done"
}

spark_run() {
  shape=$1; docs=$2; lake=$3
  rm -rf "$ROOT/out/spark"
  # shellcheck source=scripts/rivals5m_env.sh
  . "${SPARK_ENV:-$REPO/scripts/rivals5m_env.sh}"
  /usr/bin/time -l "$SPY" scripts/spark_fnbench.py --shape "$shape" --docs "$docs" ${lake:+--lake "$lake"} --out "$ROOT/out/spark" \
    --tsv "$RES/spark.tsv" --reps $REPS --jars "$(jars)" --connections "$CONN" --artifacts bench/rivals5m \
    --shuffle-partitions $SHUFFLE --driver-memory $DRIVER_MEM --export "${SPARK_EXPORT:-}" \
    > "$RES/log-$shape-spark.out" 2> "$RES/log-$shape-spark.time"
  jvm=$(awk -v s="$shape" '$1==s {print $3}' "$RES/spark.tsv.rss" | tail -1)
  printf '%s\tspark\t%s\n' "$shape" "$((jvm * 1024))" >> "$RES/rss.tsv"
  echo "spark $shape done"
}

duck_run() {
  shape=$1; shift
  rm -rf "$ROOT/out/duckdb"; mkdir -p "$ROOT/out/duckdb"
  /usr/bin/time -l $PY scripts/rivals5m_duckdb.py --shape "$shape" --lake $ROOT --out $ROOT/out/duckdb --tsv "$RES/duckdb.tsv" --reps $REPS "$@" \
    > "$RES/log-$shape-duckdb.out" 2> "$RES/log-$shape-duckdb.time"
  printf '%s\tduckdb\t%s\n' "$shape" "$(rss "$RES/log-$shape-duckdb.time")" >> "$RES/rss.tsv"
  echo "duckdb $shape done"
}

polars_run() {
  shape=$1; shift
  rm -rf "$ROOT/out/polars"; mkdir -p "$ROOT/out/polars"
  /usr/bin/time -l $PY scripts/rivals5m_polars.py --shape "$shape" --lake $ROOT --out $ROOT/out/polars --tsv "$RES/polars.tsv" --reps $REPS "$@" \
    > "$RES/log-$shape-polars.out" 2> "$RES/log-$shape-polars.time"
  printf '%s\tpolars\t%s\n' "$shape" "$(rss "$RES/log-$shape-polars.time")" >> "$RES/rss.tsv"
  echo "polars $shape done"
}

# mfconv <label> <shards>: the Go decode step of the EBCDIC stand-in, one process per rep
mfconv_run() {
  label=$1; shards=$2
  for rep in $(seq 0 $((REPS - 1))); do
    rm -rf "$ROOT/decoded/$label"; mkdir -p "$ROOT/decoded/$label"
    if [ "$shards" = 1 ]; then out=$ROOT/decoded/$label/txn.parquet; else out=$ROOT/decoded/$label; fi
    /usr/bin/time -l "$SCRATCH/mainframeconv" -copybook bench/rivals5m/layouts/txn.cpy -data "$ROOT/ebcdic/txn.dat" \
      -shards "$shards" -out "$out" > /dev/null 2> "$RES/log-mfconv-$label.time"
    printf 'ebcdic_ingest\t%s\tdecode\t%s\t%s\t%s\n' "$label" "$rep" "$ROWS" "$(wall "$RES/log-mfconv-$label.time")" >> "$RES/go.tsv"
    printf 'ebcdic_ingest\t%s\t%s\n' "$label" "$(rss "$RES/log-mfconv-$label.time")" >> "$RES/rss.tsv"
  done
  echo "mainframeconv $label done"
}

# extract_run <label> <workers>: stage one of the Artio EBCDIC pipeline. artio-extract decodes the
# copybook-described file to Parquet (and writes its manifest); one process per rep, like mfconv_run.
# Fixed-length records, so -decode-workers applies; 0 is the default single-core decode.
extract_run() {
  label=$1; workers=$2
  for rep in $(seq 0 $((REPS - 1))); do
    rm -rf "$ROOT/extracted/$label"; mkdir -p "$ROOT/extracted/$label"
    /usr/bin/time -l "$ARTIO_EXTRACT" unload -copybook bench/rivals5m/layouts/txn.cpy -data "$ROOT/ebcdic/txn.dat" \
      -encoding ebcdic -record-format fixed -decode-workers "$workers" -table txn \
      -out "$ROOT/extracted/$label/txn.parquet" -manifest "$ROOT/extracted/$label/txn.manifest.json" > /dev/null 2> "$RES/log-extract-$label.time"
    printf 'ebcdic_ingest\t%s\textract\t%s\t%s\t%s\n' "$label" "$rep" "$ROWS" "$(wall "$RES/log-extract-$label.time")" >> "$RES/go.tsv"
    printf 'ebcdic_ingest\t%s\t%s\n' "$label" "$(rss "$RES/log-extract-$label.time")" >> "$RES/rss.tsv"
  done
  echo "artio-extract $label done"
}

# extract_engine <label> <workers>: both stages. The extract's Parquet is registered as the Iceberg table
# lake.bench.txn_extract (zero copy, TestRivals5mRegister: the engine reads Parquet through a catalog),
# then ebcdic_ingest_engine.pipeline.json casts and writes the target the Spark run writes. Today the
# hand-off is the files, so the two stage times add up; the designed hand-off is a stream.
extract_engine() {
  # own names: extract_run and go_run assign $label and $workers themselves,
  # and POSIX sh functions share one namespace with their caller.
  elabel=$1; eworkers=$2
  extract_run "x$elabel" "$eworkers"
  # the register step is a mode of the runner test binary built by prep
  rm -rf "$ROOT/lake-extract-$elabel"
  R5M_REGISTER=$ROOT/extracted/x$elabel R5M_DIR=$ROOT/lake-extract-$elabel "$SCRATCH/runner.test" -test.run Rivals5mRegister -test.count=1 > "$RES/log-register-x$elabel.out"
  go_run ebcdic_ingest "xengine$elabel" "$DOCS/ebcdic_ingest_engine.pipeline.json" "$ROOT/lake-extract-$elabel"
}

compare() { # engine reference [shape]
  $PY scripts/rivals5m_compare.py --root $ROOT --engine "$1" --reference "$2" --shapes "$3" --result-tsv "$RES/match.tsv" | tee -a "$RES/compare.log" || true
}

run_shape() {
  shape=$1
  lake=$ROOT/lake
  case $shape in
    ebcdic_ingest)
      mfconv_run mfconv1 1
      mfconv_run mfconv12 12
      # two-step stand-in: DuckDB and Polars load mainframeconv's Parquet, cast, write
      DEC=$ROOT/decoded/mfconv1/txn.parquet
      duck_run ebcdic_ingest_step2 --decoded "$DEC"
      polars_run ebcdic_ingest_step2 --decoded "$DEC"
      if [ -n "$ARTIO_EXTRACT" ] && [ -x "$ARTIO_EXTRACT" ]; then
        extract_engine 1 0
        extract_engine 12 12
        # out/go now holds the engine stage's output (12-way input); it is gated against the reference below
        compare go duckdb ebcdic_ingest
      else
        echo "skip: ebcdic_ingest extract+engine (no --artio-extract <binary> / ARTIO_EXTRACT)" >&2
      fi
      # single stage: the engine decodes the file in process through artio-decode (source kind file,
      # layout copybook) and writes the target; no intermediate Parquet. The same document Spark runs.
      go_run ebcdic_ingest go-single "$DOCS/ebcdic_ingest.pipeline.json" $lake
      spark_run ebcdic_ingest "$DOCS/ebcdic_ingest.pipeline.json" ""
      ;;
    scd2_merge)
      go_run scd2_merge go4w "$DOCS/scd2_initial.pipeline.json,$DOCS/scd2_merge.pipeline.json" $ROOT/lake-scd2
      spark_run scd2_merge "$DOCS/scd2_initial.pipeline.json,$DOCS/scd2_merge.pipeline.json" $ROOT/lake-scd2
      compare spark go scd2_merge
      rm -rf $ROOT/out/*
      return
      ;;
    postgres_ingest|postgres_join_agg)
      go_run $shape go4w-r1 "$DOCS/$shape.pipeline.json" $lake 1
      go_run $shape go4w-r8 "$DOCS/$shape.pipeline.json" $lake 8
      spark_run $shape "$DOCS/$shape.pipeline.json" $lake
      duck_run $shape
      polars_run $shape
      ;;
    *)
      go_run $shape go4w "$DOCS/$shape.pipeline.json" $lake
      spark_run $shape "$DOCS/$shape.pipeline.json" $lake
      duck_run $shape
      case $shape in scalar_extra|everything) ;; *) polars_run $shape ;; esac
      ;;
  esac
  if [ "$shape" = ebcdic_ingest ]; then
    compare duckdb duckdb ebcdic_ingest; compare spark duckdb ebcdic_ingest; compare polars duckdb ebcdic_ingest
    # out/go is the single-stage run's output (the two-stage output was gated above)
    [ -d "$ROOT/out/go" ] && compare go duckdb ebcdic_ingest
  else
    compare spark go "$shape"; compare duckdb go "$shape"; compare polars go "$shape"
  fi
  rm -rf $ROOT/out/*
}

case ${1:-} in
  prep) prep ;;
  clean) clean ;;
  profile)
    shape=$2
    export R5M_CPUPROFILE=$ROOT/prof
    REPS=3 go_run "$shape" go4w-prof "$DOCS/$shape.pipeline.json" $ROOT/lake
    go tool pprof -top -nodecount=25 "$SCRATCH/runner.test" "$ROOT/prof/$shape.prof" 2>/dev/null | head -40
    ;;
  run)
    # Always rebuild the Go side from the working tree: a run after new
    # commits otherwise measures whatever prep built last (it happened once).
    go build -o "$SCRATCH/artio-etl" ./cmd/artio-etl
    go build -o "$SCRATCH/ebcdicgen" ./cmd/ebcdicgen
    go test -c -o "$SCRATCH/runner.test" ./internal/runner/
    shift
    while [ $# -gt 0 ]; do
      case $1 in
        --artio-extract) ARTIO_EXTRACT=$2; shift 2 ;;
        *) echo "unknown option $1" >&2; exit 2 ;;
      esac
    done
    for s in $SHAPES; do run_shape "$s"; done ;;
  *) echo "usage: $0 prep|run|profile <shape>|clean" >&2; exit 2 ;;
esac
