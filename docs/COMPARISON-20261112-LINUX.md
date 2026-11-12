# The Go engine against DuckDB and Polars on Linux, 50 million rows, 12 November 2026

The fourteenth round's measurement (`docs/RIVALS.md`, "Fourteenth round: peak memory
at 50M rows"): every shape of the fifth-round harness on a leased Linux server, Go
engine at `72850e9` against DuckDB 2.0.0 and Polars 2.1.0, with the correctness gate
before any time counts. The box is an AMD EPYC 9255, 24 cores, 48 threads, 377 GB,
Ubuntu 26.04, Go 1.26.8, the lake on a local NVMe; Spark was not run (no JVM on the
box). Best of three timed reps after the warm-up; peak resident set from
`/usr/bin/time` over all four reps; 12 writers (the default from 48 threads). Raw
files: `results-final/` in the box harvest.

## 50,000,000 rows, milliseconds

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | 16,408 | 25,298 | **12,476** |
| scalar_extra | **19,105** | 31,858 | – |
| filter_heavy | **54** | 65 | 93 |
| window_wide | 722 | **703** | 2,406 |
| aggregate_wide | **1,012** | 1,362 | 1,346 |
| explode_agg | 748 | **436** | 608 |
| join_window_agg | 485 | 348 | **250** |
| everything | **1,681** | 1,943 | – |
| quality_gate | 1,269 | 2,093 | **542** |
| postgres_ingest, 8 readers | 3,081 | **2,957** | 4,763 |
| postgres_ingest, 24 readers | **1,690** | 2,957 | 4,763 |
| postgres_join_agg, 8 readers | 739 | **315** | 1,053 |
| postgres_join_agg, 24 readers | 432 | **315** | 1,053 |
| scd2_merge, initial / merge | 10,757 / 19,522 | – | – |
| ebcdic_ingest, single stage | 5,045 | step 2: 4,621 | step 2: **1,886** |

The DuckDB and Polars EBCDIC figures are the second step only, over Parquet that
mainframeconv decoded first (159 s on one core, 26 s on twelve); the Go figure is the
whole job, 50 million copybook records decoded, cast and written to Iceberg in one
process. The Postgres shapes read the 50M-row table in a local Postgres 16 container;
`--source-readers` above eight is opt-in because batches then arrive unordered.

## Peak resident memory, 50,000,000 rows, GB

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | **32.0** | 102.1 | 83.3 |
| scalar_extra | **28.0** | 132.5 | – |
| filter_heavy | 1.6 | **0.5** | 1.6 |
| window_wide | 34.4 | **4.2** | 10.6 |
| aggregate_wide | 12.2 | **8.0** | 12.2 |
| explode_agg | **5.9** | 7.2 | 6.2 |
| join_window_agg | 9.9 | 9.0 | **3.7** |
| everything | 23.7 | **14.1** | – |
| quality_gate | 10.8 | 13.2 | **10.0** |
| postgres_ingest, 8 / 24 readers | **2.9** / 4.4 | 16.5 | 16.7 |
| postgres_join_agg, 8 / 24 readers | 1.3 / 1.8 | **1.2** | 1.4 |
| scd2_merge | 9.8 | – | – |
| ebcdic_ingest, single stage | **4.3** | step 2: 10.3 | step 2: 26.8 |

At the start of the round the Go engine held 74 GB on everything, 84 GB on scalar_wide
and 92 GB on scalar_extra on this box. The harness runs four reps of a shape in one
process and the figure is the maximum over them; for the Go engine that includes the
previous rep's frames until the collector reclaims them (DuckDB and Polars free theirs
at once). One rep in a process of its own, measured twice: window_wide 12.5 and 12.6 GB,
everything 14.8 and 18.5 GB. window_wide's resident set lands at 16 or at
30 to 34 GB from run to run, depending on where a collection falls against the window
pass that allocates its eleven answer columns at once; this run landed high.

## Correctness

26 gated comparisons, 26 MATCH: every DuckDB and Polars output against the Go
engine's (the EBCDIC shape against DuckDB's second step) by the rule of
`scripts/rivals5m_compare.py`, after a full outer join on each shape's key.

## 5,000,000 rows on the same box, milliseconds

| shape | Go | DuckDB | Polars | Go GB | DuckDB GB | Polars GB |
|---|---:|---:|---:|---:|---:|---:|
| scalar_wide | **1,666** | 4,805 | 1,986 | 16.3 | 25.6 | 13.1 |
| scalar_extra | **1,956** | 5,503 | – | 18.3 | 27.3 | – |
| filter_heavy | **55** | 99 | 95 | 1.9 | 0.5 | 1.6 |
| window_wide | **117** | 175 | 283 | 4.2 | 2.8 | 1.9 |
| aggregate_wide | **112** | 340 | 132 | 2.1 | 2.0 | 2.2 |
| explode_agg | 109 | 155 | **73** | 1.2 | 1.6 | 1.4 |
| join_window_agg | 63 | 103 | **47** | 1.4 | 2.0 | 0.8 |
| everything | **201** | 415 | – | 3.6 | 5.1 | – |
| quality_gate | 153 | 303 | **92** | 4.5 | 3.7 | 1.8 |
| scd2_merge, initial / merge | 259 / 1,850 | – | – | 4.0 | – | – |
| ebcdic_ingest, single stage | 513 | step 2: 528 | step 2: **162** | 4.0 | 4.8 | 3.3 |

22 gated comparisons, 22 MATCH. The Postgres shapes read the 50M-row table and are in
the 50M table only.
