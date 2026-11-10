# Engine comparison on Linux, 10 November 2026

The fifth-round shapes (`docs/COMPARISON-20261104.md`) measured on a leased
Linux box instead of the laptop, at the usual 5,000,000 rows and at
50,000,000, against DuckDB and Polars. The PySpark engine was not run: there
is no JVM on the box. Every number is the best of the timed reps after the
warm-up, in milliseconds, from the harness the earlier rounds used
(`scripts/rivals5m_run.sh`, copied as `scripts/rivals5m_run_linux.sh` /
`rivals50m_run_linux.sh` on the box with `/usr/bin/time -f` in place of the
macOS `-l`, the host Docker socket, and the Spark stage removed). Every shape
with a gate matched DuckDB and Polars bit for bit, except where noted.

## The box

AMD EPYC 9255, 24 cores / 48 threads, 755 GB RAM, two 3.5 TB NVMe mirrored
into root, Ubuntu 26.04, Go 1.26.10, Python 3.12.16, DuckDB 2.0.0, Polars
2.1.0, Postgres 16 in a container. The lake and the outputs sat on tmpfs.

## What the first 50M pass found

The engine over-read a lake whose data files exceed 128 MiB: 85,651,584 rows
for a 50,000,000-row lake. iceberg-go splits such a file into byte-range
tasks sharing one file, the fast scan treated the first task as the whole
file, and the remaining ranges were read again by the fallback reader
(`7a27e2a`, `sources.PlanWholeFiles`). Every file in the earlier rounds was
under 128 MiB, which is why a week of 5M-row measurement never saw it. Two
aggregate columns then still mismatched, and both were the harness: the
generator's `updated_at` repeats every 31,536,000 rows, so `min_by` had ties
above that, and the DuckDB/Polars references computed an exact lower
quantile where the document asks for `percentile_approx`, which the engine
computes identically to Spark 4.2 at every group size tried (`d60d1ec`).

## 50,000,000 rows, 48 threads, 8 writers

| shape | Go, before the thirteenth round | Go | DuckDB | Polars |
|---|---:|---:|---:|---:|
| scalar_wide | 13,008 | 13,008 | 30,617 | 25,880 |
| scalar_extra | 15,288 | 15,288 | 42,084 | – |
| filter_heavy | 109 | **52** | 64 | 98 |
| window_wide | 1,186 | **705** | 1,158 | 4,925 |
| aggregate_wide | 1,150 | 1,150 | 1,982 | 1,702 |
| explode_agg | 829 | 648–874 | 837 | 1,017 |
| join_window_agg | 744 | **451** | 609 | 437 |
| everything | 2,863 | **1,686** | 3,904 | – |
| quality_gate | 1,250 | **893** | 1,967 | 832 |
| postgres_ingest, 8 readers | 3,710 | 3,087 | 2,485 | 4,924 |
| postgres_ingest, 24 readers | – | **1,596** | 2,485 | 4,924 |
| postgres_join_agg, 8 readers | 777 | 764 | 610 | 1,132 |
| postgres_join_agg, 24 readers | – | **442** | 610 | 1,132 |
| scd2_merge, initial / merge | 10,366 / 20,592 | – | – | – |
| EBCDIC, single stage | 5,505 | – | step 2: 4,895 | step 2: 2,616 |

The scalar and aggregate rows are the fixed-lake run before the thirteenth
round and were not re-measured. explode_agg varies between 570 and 874 ms
from session to session on this box and has no stable gain. Peak resident
memory at 50M under the new GC default: everything 82 GB, window_wide 43 GB,
join_window_agg about 11 GB; DuckDB 12.9 / 2.9 / 7.4 GB and Polars up to
79 GB on scalar_wide. Postgres at the default eight readers is 1.24× DuckDB:
one server backend delivers about 2.5M rows a second, so the gain above eight
comes from more backends, and `--source-readers` above eight stays opt-in
because batches then arrive unordered.

## 5,000,000 rows, 48 threads, 4 writers, the new build

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | 1,646 | 4,910 | 3,256 |
| scalar_extra | 1,933 | 5,967 | – |
| filter_heavy | 60 | 101 | 98 |
| window_wide | 116 | 186 | 514 |
| aggregate_wide | 117 | 346 | 169 |
| explode_agg | 126 | 160 | 89 |
| join_window_agg | 62 | 110 | 54 |
| everything | 191 | 532 | – |
| quality_gate | 162 | 285 | 113 |
| scd2_merge, initial / merge | 228 / 1,683 | – | – |
| EBCDIC, single stage | 491 | step 2: 570 | step 2: 239 |

The two Postgres shapes in this pass ran against the 50M-row table the
container still held and are reported in the 50M table above. 26 gated
comparisons, 26 matches.

## What the thirteenth round changed (`docs/RIVALS.md`, "Thirteenth round")

- arrow-go decodes every zstd page through one shared decoder that allows
  `min(4, GOMAXPROCS)` concurrent decodes, so a 50M-row scan ran on about
  6.5 of 48 cores whatever else was tuned. A pooled decoder per caller took
  join_window_agg's scan from 250 to 60 ms and moved filter_heavy,
  quality_gate, window_wide and everything with it (`dfd55ad`; the encoder
  and quality_gate's compression are untouched).
- The default GOGC follows the memory the process may use: 100 below
  32 GiB, 200 from 32 GiB, 400 from 128 GiB; `SNOOK_GOGC` and `GOGC` still
  win and the 80% soft limit is unchanged (`33844a2`).
- Collect fills flat columns on every core (`184f038`); the reader admits a
  quarter of the threads' worth of row groups from 24 threads up (`dfd55ad`);
  partitioned Postgres reads decode the binary protocol straight into the
  staging columns and readers may go up to the thread count (`345710b`); the
  Iceberg writer default is a quarter of the threads, at most twelve, from
  48 threads up (`6dfb3dc`).

Not done: a radix or parallel sort for the window pass (sort is 6% of CPU in
a phase that is 20% of the wall), COPY BINARY for Postgres, and a 60–100 ms
stretch at six cores in the join_window_agg tail that was sampled but not
attributed.

Raw results: the estate harvest under
`estate-lab/results-20261109/src4-Snook7/` (`rivals5m-linux/{5m,50m,50m-fixed,50m-13th,5m-13th}`).
