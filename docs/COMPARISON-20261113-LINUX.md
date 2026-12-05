# The Go engine against DuckDB and Polars on Linux, 50 million rows, 13 November 2026

*Measured before the 25 November 2026 rename, when the tools were called snook-etl, snook-extract and snook-decode; the names below are today's, and the code and the numbers are unchanged.*

The fifteenth round's measurement (`docs/RIVALS.md`, "Fifteenth round: a window block's
row order becomes a choice"): every shape of the fifth-round harness on one leased Linux
server, Go engine at `7320140` against DuckDB 2.0.0 and Polars 2.1.0, with the correctness
gate before any time counts. The box is an AMD EPYC 9254, 24 cores, 48 threads, 377 GB,
Ubuntu 26.04, Go 1.26.8, the lake on three NVMe drives in an md RAID1 (the harness waited
for the array's initial resync to finish); Spark was not run (no JVM on the box). Best of
three timed reps after the warm-up; peak resident set from `/usr/bin/time` over all four
reps, in MiB / 1000 as in the earlier documents; 12 writers, the engine's default from 48
threads. Nothing here is comparable with `COMPARISON-20261112-LINUX.md`: another box, and
that run's harness pinned four writers.

## 50,000,000 rows, milliseconds

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | **11,426** | 45,937 | 14,504 |
| scalar_extra | **13,385** | 56,254 | – |
| filter_heavy | **75** | 81 | 119 |
| window_wide | **779** | 840 | 3,077 |
| aggregate_wide | **1,072** | 1,704 | 2,265 |
| explode_agg | 825 | **557** | 773 |
| join_window_agg | 1,151 | 454 | **306** |
| everything | **2,213** | 2,428 | – |
| quality_gate | 1,027 | 3,313 | **873** |
| postgres_ingest, 8 readers | **4,133** | 5,116 | 6,709 |
| postgres_ingest, 24 readers | **2,119** | 5,116 | 6,709 |
| postgres_join_agg, 8 readers | 1,124 | **484** | 1,533 |
| postgres_join_agg, 24 readers | 588 | **484** | 1,533 |
| scd2_merge, initial / merge | 13,647 / 24,143 | – | – |
| ebcdic_ingest, single stage | 5,450 | step 2: 8,447 | step 2: **2,660** |

ebcdic_ingest in stages: mainframeconv 212 s on one core and 28.9 s on twelve;
artio-extract 28.2 s and 5.1 s; the engine over the extract's shards 23.5 s (one shard) and
21.1 s (twelve). 26 gated comparisons, 26 matches.

join_window_agg is not steady on the Go side: the best timed rep of five four-run
processes was 1,151 (the harness run above), 650, 741, 685 and 952 ms, single reps from
650 to 1,400. Four writers and `ARTIO_WINDOW_ORDERED=never` show the same spread. DuckDB
(454 and 445 ms in two processes) and Polars (306 and 309) are steady. Not yet explained.

## Peak resident memory at 50,000,000 rows, GB

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | **49.8** | 102.0 | 83.4 |
| scalar_extra | **46.5** | 132.4 | – |
| filter_heavy | 1.4 | **0.5** | 1.4 |
| window_wide | 8.9 | **4.1** | 10.4 |
| aggregate_wide | 10.2 | **7.8** | 10.9 |
| explode_agg | 9.0 | 7.0 | **6.1** |
| join_window_agg | 5.5 | 8.8 | **3.7** |
| everything | **10.3** | 13.8 | – |
| quality_gate | 12.6 | 11.6 | **10.5** |
| postgres_ingest, 8 / 24 readers | **4.5 / 6.4** | 16.7 | 17.4 |
| postgres_join_agg, 8 / 24 readers | 1.3 / 1.5 | **1.2** | 1.4 |
| scd2_merge | 9.1 | – | – |
| ebcdic_ingest, single stage | 7.3 | step 2: 9.8 | step 2: 26.7 |

One run to a process: window_wide 7.3 to 7.6 GB, everything 7.6 to 7.9 GB, join_window_agg
4.7 GB.

## Writers: twelve against four, Go engine, 50M

| shape | 12 writers, ms / GB | 4 writers, ms / GB |
|---|---:|---:|
| scalar_wide | 11,426 / 49.8 | 19,164 / 27.5 |
| scalar_extra | 13,385 / 46.5 | 22,484 / 25.0 |
| filter_heavy | 75 / 1.4 | 79 / 1.6 |
| window_wide | 779 / 8.9 | 794 / 10.2 |
| aggregate_wide | 1,072 / 10.2 | 1,150 / 9.7 |
| explode_agg | 825 / 9.0 | 927 / 5.5 |
| join_window_agg | 650 to 1,151 / 5.5 | 672 / 5.8 |
| everything | 2,213 / 10.3 | 2,274 / 9.8 |
| quality_gate | 1,027 / 12.6 | 1,496 / 10.1 |

The shapes that write every row are 1.5 to 1.7x faster with twelve and hold nearly twice
the memory; the rest do not depend on the count (explode_agg writes 16 rows: its resident
figure moves between processes, not with the writers). The four-writer column is what the
12 November document measured on its box.

## The window's row order, window_wide at 50M

| | rows leave | time, best rep | peak RSS, four runs | peak RSS, one run | output |
|---|---|---:|---:|---:|---:|
| Go, `preserveOrder` off | by partition | 673 to 786 ms | 8.8 to 9.8 GB | 7.3 to 7.6 GB | 53 MB |
| DuckDB | by partition | 838 to 840 ms | 4.1 GB | – | 84 MB |
| Go, `preserveOrder` on | as read | 986 to 1,003 ms | 10.6 to 11.3 GB | 9.6 GB | 28 MB |
| Polars | as read | 3,050 to 3,077 ms | 10.3 to 10.4 GB | – | 32 MB |

Ranges are over the processes run: four at the default (the harness's among them), three
with the field set, two each for DuckDB and Polars. DuckDB and Polars have one row each:
neither run has the other order. Both matched the Go output in both settings, 2,500,000
rows and 14 columns. At 5M the two settings are level (155 and 159 ms).

## 5,000,000 rows on the same box, milliseconds

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | **1,306** | 7,310 | 2,131 |
| scalar_extra | **1,488** | 8,778 | – |
| filter_heavy | **81** | 126 | 122 |
| window_wide | **150** | 203 | 396 |
| aggregate_wide | **127** | 465 | 212 |
| explode_agg | 113 | 209 | **94** |
| join_window_agg | 81 | 148 | **60** |
| everything | **295** | 538 | – |
| quality_gate | 149 | 528 | **133** |
| scd2_merge, initial / merge | 335 / 2,430 | – | – |
| ebcdic_ingest, single stage | 592 | step 2: 932 | step 2: **209** |

22 gated comparisons, 22 matches.
