# The Go engine against DuckDB and Polars on Linux, 50 million rows, 13 November 2026, second box

*Measured before the 25 November 2026 rename, when the tools were called snook-etl, snook-extract and snook-decode; the names below are today's, and the code and the numbers are unchanged.*

The sixteenth round's measurement (`docs/RIVALS.md`, "Sixteenth round: the joins"): every
shape of the fifth-round harness on one leased Linux server, Go engine at `826b35a` against
DuckDB 2.0.0 and Polars 2.1.0, with the correctness gate before any time counts. The box is
an AMD EPYC 9254, 24 cores, 48 threads, 188 GB, Ubuntu 26.04, Go 1.26.8, the lake on two
NVMe drives in an md RAID1 (the harness waited for the array's initial resync to finish);
Spark was not run (no JVM on the box). Best of three timed reps after the warm-up; peak
resident set from `/usr/bin/time` over all four reps, in MiB / 1000 as in the earlier
documents; 12 writers, the engine's default from 48 threads. Not comparable in detail with
`COMPARISON-20261113-LINUX.md`: the same model of processor on another box with half the
memory, and a build with the bounded window form.

The box came with transparent huge pages off (`/sys/kernel/mm/transparent_hugepage/enabled`
at `never`). The 50M and 5M rounds below ran at that setting; the 50M round was then run
again with it at `always`, which is the setting the README asks for, and that table follows.
The two Postgres shapes of the first 50M round were re-measured in a separate pass after the
round (the table they read had been reloaded at 5M rows between two harness runs); their
rows below are from that pass, same setting, 49,998,173 rows read.

## 50,000,000 rows, milliseconds, huge pages off

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | **12,604** | 96,374 | 14,152 |
| scalar_extra | **14,326** | 137,334 | – |
| filter_heavy | **67** | 82 | 121 |
| window_wide | **793** | 849 | 3,175 |
| aggregate_wide | **1,133** | 1,726 | 2,477 |
| explode_agg | 962 | **586** | 691 |
| join_window_agg | 645 | 512 | **343** |
| everything | **2,328** | 2,549 | – |
| quality_gate | 1,203 | 4,013 | **917** |
| postgres_ingest, 8 readers | **4,056** | 5,713 | 6,827 |
| postgres_ingest, 24 readers | **2,254** | 5,713 | 6,827 |
| postgres_join_agg, 8 readers | 1,120 | **481** | 1,525 |
| postgres_join_agg, 24 readers | 598 | **481** | 1,525 |
| scd2_merge, initial / merge | 13,896 / 24,410 | – | – |
| ebcdic_ingest, single stage | 5,974 | step 2: 8,262 | step 2: **2,699** |

ebcdic_ingest in stages: mainframeconv 211,600 ms on one core and 28,860 on twelve; artio-extract 28,420 and 5,210; the engine over the extract's shards 23,482 (one shard) and 21,195 (twelve). 26 gated comparisons, 26 matches, and 4 of 4 in
the Postgres pass.

The Go reps on the window shapes, warm-up first: window_wide 805, 1,501, 867, 793;
join_window_agg 866, 1,008, 645, 863; everything 2,400, 2,555, 2,402, 2,328.
The spread on the first two is the rep-to-rep churn the sixteenth round explains (the
runtime returning pages after each phase-boundary collection and the next phase faulting
them back); DuckDB and Polars are steady on both.

## Peak resident memory at 50,000,000 rows, GB, huge pages off

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | **49.0** | 100.0 | 83.1 |
| scalar_extra | **47.0** | 130.4 | – |
| filter_heavy | 1.3 | **0.5** | 1.5 |
| window_wide | 8.3 | **4.0** | 10.3 |
| aggregate_wide | 10.1 | **7.8** | 10.9 |
| explode_agg | **5.2** | 6.9 | 5.9 |
| join_window_agg | 5.1 | 8.8 | **3.7** |
| everything | **8.7** | 14.0 | – |
| quality_gate | 12.8 | 13.2 | **10.1** |
| postgres_ingest, 8 / 24 readers | 4.2 / 5.7 | 15.3 | 17.5 |
| postgres_join_agg, 8 / 24 readers | 1.2 / 2.2 | 1.3 | 1.3 |
| scd2_merge | 9.9 | – | – |
| ebcdic_ingest, single stage | 7.4 | step 2: 9.1 | step 2: 26.7 |

## 50,000,000 rows, milliseconds, huge pages on

The same box, lake, build and harness, with `transparent_hugepage/enabled` at `always`; the
Postgres table reloaded at 50M rows (50,000,696) before the round.

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | **12,403** | 80,443 | 14,016 |
| scalar_extra | **14,263** | 112,988 | – |
| filter_heavy | **66** | 76 | 109 |
| window_wide | **816** | 849 | 3,121 |
| aggregate_wide | **1,060** | 1,595 | 1,910 |
| explode_agg | 764 | **570** | 899 |
| join_window_agg | 567 | 492 | **340** |
| everything | **2,297** | 2,483 | – |
| quality_gate | 1,174 | 2,427 | **875** |
| postgres_ingest, 8 readers | 3,987 | **3,737** | 5,412 |
| postgres_ingest, 24 readers | **2,173** | 3,737 | 5,412 |
| postgres_join_agg, 8 readers | 1,141 | **481** | 1,564 |
| postgres_join_agg, 24 readers | 599 | **481** | 1,564 |
| scd2_merge, initial / merge | 13,243 / 22,800 | – | – |
| ebcdic_ingest, single stage | 5,942 | step 2: 5,500 | step 2: **2,674** |

ebcdic_ingest in stages: mainframeconv 211,100 ms on one core and 27,840 on twelve; artio-extract 28,010 and 5,290; the engine over the extract's shards 23,320 (one shard) and 20,957 (twelve). 26 gated comparisons, 26 matches.

The Go reps: window_wide 776, 816, 844, 861; join_window_agg
591, 602, 567, 583; everything 2,338, 2,394, 2,297, 2,372;
explode_agg 819, 764, 776, 782. The churn is gone: join_window_agg's four reps
sit within 35 ms of each other, and its best timed rep is within 75 ms of DuckDB's where the
fifteenth round's box had it 700 ms behind. DuckDB and Polars move by a few percent either
way between the two settings, except DuckDB's two scalar shapes, which take a fifth longer with huge pages off, and its
quality gate, which takes two thirds longer.

## Peak resident memory at 50,000,000 rows, GB, huge pages on

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | **47.9** | 108.5 | 84.2 |
| scalar_extra | **45.9** | 137.8 | – |
| filter_heavy | 1.3 | **0.8** | 1.9 |
| window_wide | 8.4 | **4.7** | 10.8 |
| aggregate_wide | 10.4 | **8.4** | 11.6 |
| explode_agg | **5.4** | 7.9 | 6.6 |
| join_window_agg | 4.7 | 9.0 | **4.1** |
| everything | **8.4** | 15.6 | – |
| quality_gate | 13.2 | 12.2 | **10.8** |
| postgres_ingest, 8 / 24 readers | 4.4 / 6.3 | 14.4 | 18.4 |
| postgres_join_agg, 8 / 24 readers | 1.1 / 1.7 | 2.0 | 1.8 |
| scd2_merge | 9.9 | – | – |
| ebcdic_ingest, single stage | 7.6 | step 2: 11.1 | step 2: 27.2 |

## 5,000,000 rows on the same box, milliseconds, huge pages off

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | **1,387** | 7,508 | 2,042 |
| scalar_extra | **1,618** | 8,723 | – |
| filter_heavy | **85** | 129 | 122 |
| window_wide | **155** | 226 | 379 |
| aggregate_wide | **131** | 462 | 217 |
| explode_agg | 130 | 213 | **105** |
| join_window_agg | 77 | 152 | **65** |
| everything | **297** | 553 | – |
| quality_gate | 158 | 503 | **140** |
| postgres_ingest, 8 readers | 441 | **419** | 604 |
| postgres_ingest, 24 readers | **272** | 419 | 604 |
| postgres_join_agg, 8 readers | 129 | **60** | 174 |
| postgres_join_agg, 24 readers | 85 | **60** | 174 |
| scd2_merge, initial / merge | 315 / 2,572 | – | – |
| ebcdic_ingest, single stage | 639 | step 2: 952 | step 2: **216** |

ebcdic_ingest in stages: mainframeconv 24,910 ms on one core and 3,140 on twelve; artio-extract 2,960 and 580; the engine over the extract's shards 2,371 (one shard) and 653 (twelve). 28 gated comparisons, 28 matches. The Postgres
table held 4,999,585 rows for this round.

## Peak resident memory at 5,000,000 rows, GB

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | 20.5 | 29.4 | **12.3** |
| scalar_extra | **23.6** | 29.3 | – |
| filter_heavy | 1.6 | **0.6** | 1.5 |
| window_wide | 2.2 | 2.4 | **1.8** |
| aggregate_wide | 2.2 | **2.1** | **2.1** |
| explode_agg | **1.3** | 1.4 | 1.4 |
| join_window_agg | 0.9 | 2.1 | **0.8** |
| everything | **2.4** | 4.7 | – |
| quality_gate | 4.5 | 3.8 | **1.9** |
| postgres_ingest, 8 / 24 readers | 3.5 / 3.6 | 2.5 | 2.2 |
| postgres_join_agg, 8 / 24 readers | 0.4 / 0.5 | 0.4 | 0.5 |
| scd2_merge | 4.0 | – | – |
| ebcdic_ingest, single stage | 6.9 | step 2: 4.7 | step 2: 3.3 |

## 5,000,000 rows, huge pages on

The 5M round again with `transparent_hugepage/enabled` at `always`, the Postgres table at
5,000,232 rows.

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | 1,368 | 5,931 | 1,918 |
| scalar_extra | 1,605 | 6,243 | – |
| filter_heavy | 75 | 118 | 113 |
| window_wide | 153 | 189 | 377 |
| aggregate_wide | 122 | 408 | 189 |
| explode_agg | 148 | 187 | 113 |
| join_window_agg | 72 | 111 | 57 |
| everything | 299 | 456 | – |
| quality_gate | 169 | 362 | 137 |
| postgres_ingest, 8 readers | 455 | 376 | 536 |
| postgres_ingest, 24 readers | 260 | 376 | 536 |
| postgres_join_agg, 8 readers | 134 | 60 | 170 |
| postgres_join_agg, 24 readers | 83 | 60 | 170 |
| scd2_merge, initial / merge | 310 / 2,366 | – | – |
| ebcdic_ingest, single stage | 630 | step 2: 591 | step 2: 217 |
  stages: mainframeconv 24,460 / 2,970; artio-extract 2,910 / 540; engine over shards 2,393 / 633

ebcdic_ingest in stages: mainframeconv 24,460 / 2,970; artio-extract 2,910 / 540; engine over shards 2,393 / 633. 26 gated comparisons, 26 matches.

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| scalar_wide | 19.8 | 27.0 | 13.2 |
| scalar_extra | 22.5 | 31.9 | – |
| filter_heavy | 2.0 | 0.7 | 2.0 |
| window_wide | 2.2 | 3.4 | 2.1 |
| aggregate_wide | 2.5 | 2.7 | 2.4 |
| explode_agg | 1.3 | 1.9 | 1.9 |
| join_window_agg | 0.9 | 2.8 | 1.2 |
| everything | 2.4 | 5.1 | – |
| quality_gate | 4.9 | 4.0 | 2.2 |
| postgres_ingest, 8 / 24 readers | 3.4 / 3.9 | 3.3 | 2.5 |
| postgres_join_agg, 8 / 24 readers | 0.4 / 0.5 | 1.0 | 1.0 |
| scd2_merge | 4.7 | – | – |
| ebcdic_ingest, single stage | 6.5 | step 2: 4.9 | step 2: 3.5 |

Peak resident memory, GB.

## The window's row order, window_wide at 50M, huge pages on

The fifteenth round's table on this box: two four-run processes per Go setting, 12 writers,
best timed rep and the process's peak; one run to a process for the single-run figure;
DuckDB and Polars from the 50M table above, their output sizes from a separate two-rep run.

| | rows leave | time, ms | peak RSS, four runs | one run | output |
|---|---|---:|---:|---:|---:|
| Go, `preserveOrder` off | by partition | 760 to 765 | 8.6 to 8.9 GB | 7.5 GB | 53 MB |
| DuckDB | by partition | 849 | 4.7 GB | – | 84 MB |
| Go, `preserveOrder` on | as read | 1,159 to 1,183 | 10.0 GB | 9.7 GB | 28 MB |
| Polars | as read | 3,121 | 10.8 GB | – | 32 MB |

## The Postgres shapes by reader count, 50M, huge pages on

The same box and table (50,000,000 rows), 12 writers, four runs to a process, best timed
rep. Eight readers is what the document declares (`numPartitions`), and from this build
what the engine reads it with unless `--source-readers` says otherwise; 48 is the box's
thread count, which is what DuckDB's scanner uses.

| readers | postgres_join_agg | postgres_ingest |
|---:|---:|---:|
| 8 | 1,129 to 1,145 ms, 1.1 GB | 4,193 to 4,345 ms, 4.3 GB |
| 24 | 601 to 638 ms, 1.7 GB | 2,170 to 2,204 ms, 5.5 GB |
| 48 | 532 to 545 ms, 2.1 GB | 2,107 to 2,138 ms, 5.6 GB |
| DuckDB | 481 ms, 2.0 GB | 3,737 ms, 14.4 GB |
| Polars | 1,564 ms, 1.8 GB | 5,412 ms, 18.4 GB |

## explode_agg and aggregate_wide re-measured, huge pages on

The same box, lake and harness after the distinct count was dealt (`docs/RIVALS.md`,
sixteenth round, "The distinct count, dealt"); best timed rep and peak over four runs.

| shape | Go | DuckDB | Polars |
|---|---:|---:|---:|
| explode_agg | 648 ms, 6.7 GB | **560 ms**, 8.1 GB | 1,182 ms, **6.6 GB** |
| aggregate_wide | **1,143 ms, 8.2 GB** | 1,582 ms, 8.4 GB | 1,821 ms, 11.4 GB |

