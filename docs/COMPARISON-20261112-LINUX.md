# The Go engine against DuckDB and Polars on Linux, 50 million rows, 12 November 2026

The fourteenth round's measurement (`docs/RIVALS.md`, "Fourteenth round: peak memory
at 50M rows"): every shape of the fifth-round harness on a leased Linux server, Go
engine at `9b0edb6` against DuckDB 2.0.0 and Polars 2.1.0, with the correctness gate
before any time counts. The box is an AMD EPYC 9255, 24 cores, 48 threads, 377 GB,
Ubuntu 26.04, Go 1.26.8, the lake on a local NVMe; Spark was not run (no JVM on the
box). Best of three timed reps after the warm-up; peak resident set from
`/usr/bin/time` over all four reps; 4 writers (the harness pinned `R5M_WRITERS=4`; the
engine's default from 48 threads is 12, which `COMPARISON-20261113-LINUX.md` measures on
another box, with both counts side by side). Raw files: `results-final/` in the box harvest.

## 50,000,000 rows, milliseconds

Go engine at `9b0edb6` (the fourteenth round complete), the same box, the same day.

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | 16,521 | 25,379 | **12,420** |
| scalar_extra | **18,775** | 31,816 | – |
| filter_heavy | **56** | 63 | 92 |
| window_wide | 732 | **710** | 2,424 |
| aggregate_wide | **1,077** | 1,350 | 1,324 |
| explode_agg | 704 | **423** | 778 |
| join_window_agg | 652 | 378 | **250** |
| everything | **1,835** | 1,970 | – |
| quality_gate | 1,253 | 1,951 | **540** |
| postgres_ingest, 8 readers | 2,863 | **2,843** | 4,708 |
| postgres_ingest, 24 readers | **1,703** | 2,843 | 4,708 |
| postgres_join_agg, 8 readers | 729 | **314** | 1,013 |
| postgres_join_agg, 24 readers | 433 | **314** | 1,013 |
| scd2_merge, initial / merge | 10,614 / 19,385 | – | – |
| ebcdic_ingest, single stage | 4,987 | step 2: 4,635 | step 2: **1,888** |

The DuckDB and Polars EBCDIC figures are the second step only, over Parquet that
mainframeconv decoded first (159 s on one core, 26 s on twelve); the Go figure is the
whole job, 50 million copybook records decoded, cast and written to Iceberg in one
process. The Postgres shapes read the 50M-row table in a local Postgres 16 container;
`--source-readers` above eight is opt-in because batches then arrive unordered.

## Peak resident memory, 50,000,000 rows, GB

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | **29.1** | 101.9 | 83.0 |
| scalar_extra | **24.9** | 132.6 | – |
| filter_heavy | 1.3 | **0.5** | 1.4 |
| window_wide | 10.6 | **4.1** | 10.6 |
| aggregate_wide | 9.3 | **7.7** | 12.6 |
| explode_agg | 8.7 | 7.0 | **6.0** |
| join_window_agg | 5.5 | 9.0 | **3.9** |
| everything | **10.8** | 13.9 | – |
| quality_gate | **9.3** | 11.6 | 10.0 |
| postgres_ingest, 8 / 24 readers | **2.6** / 4.5 | 15.8 | 16.9 |
| postgres_join_agg, 8 / 24 readers | **1.3** / 2.2 | 1.3 | 1.3 |
| scd2_merge | 8.3 | – | – |
| ebcdic_ingest, single stage | **4.9** | step 2: 11.7 | step 2: 26.7 |

At the start of the round the Go engine held 74 GB on everything, 84 GB on scalar_wide
and 92 GB on scalar_extra on this box. The harness runs four reps of a shape in one
process and the figure is the maximum over them; a run collects what the previous run
left before it starts. One rep in a process of its own: window_wide 9.6 GB, everything
9.4 to 10.4 GB, join_window_agg 4.7 GB. What remains above DuckDB is window_wide, whose
rows DuckDB writes in partition order while this engine keeps the input order a reader
expects, and filter_heavy's gigabyte, the scan's read-ahead on 48 threads against a
10,606-row answer.

## Correctness

26 gated comparisons, 26 MATCH: every DuckDB and Polars output against the Go
engine's (the EBCDIC shape against DuckDB's second step) by the rule of
`scripts/rivals5m_compare.py`, after a full outer join on each shape's key.

## 5,000,000 rows on the same box, milliseconds

| shape | Go | DuckDB | Polars | Go GB | DuckDB GB | Polars GB |
|---|---:|---:|---:|---:|---:|---:|
| scalar_wide | **1,731** | 4,809 | 2,060 | 15.1 | 25.6 | 12.8 |
| scalar_extra | **2,033** | 5,679 | – | 16.0 | 28.7 | – |
| filter_heavy | **58** | 100 | 98 | 1.5 | 0.5 | 1.6 |
| window_wide | **116** | 174 | 284 | 3.1 | 2.6 | 1.9 |
| aggregate_wide | **112** | 345 | 132 | 1.9 | 2.0 | 2.1 |
| explode_agg | 95 | 154 | **80** | 1.2 | 1.6 | 1.5 |
| join_window_agg | 67 | 100 | **45** | 1.0 | 2.1 | 0.8 |
| everything | **236** | 413 | – | 3.0 | 4.9 | – |
| quality_gate | 158 | 328 | **90** | 3.1 | 3.6 | 1.9 |
| scd2_merge, initial / merge | 238 / 1,828 | – | – | 3.5 | – | – |
| ebcdic_ingest, single stage | 522 | step 2: 525 | step 2: **160** | 3.9 | 4.7 | 3.3 |

22 gated comparisons, 22 MATCH. The Postgres shapes read the 50M-row table and are in
the 50M table only.
