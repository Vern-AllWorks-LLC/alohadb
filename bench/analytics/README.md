# Analytics: the 43-query `hits` benchmark, heap vs `pg_columnar`

The public web-analytics benchmark that is widely used to compare analytical
databases: one denormalized table of anonymized web-analytics page views
(`hits`, 105 columns, about 100 million rows in full) and 43 SQL queries
typical of an analytics dashboard (counts, distinct counts, top-N group-bys,
`LIKE` searches, regular expressions, sorted scans, per-counter reports).
This runner loads the same data into an ordinary heap table and into a
`pg_columnar` table (`USING columnar`) and runs the 43 queries on both.

## Method

- **Data.** The first `--rows` rows of `hits.tsv.gz`, streamed straight from
  the dataset URL (or from a local `hits.tsv`/`hits.tsv.gz`) into
  `\copy hits FROM STDIN`, so the full 16 GB compressed / 75 GB uncompressed
  file never has to be stored. `--rows 0` loads everything. The first rows of
  the file are not a random sample (the file is ordered by counter and date),
  so absolute results at small scale do not extrapolate linearly; queries 37–43
  (counter 62) do have data from about the first 0.6 M rows on.
- **Schema and queries.** The benchmark's own PostgreSQL table definition (no
  indexes) and query file, downloaded at run time from a pinned commit of the
  benchmark repository and verified by SHA-256 (they are licensed CC BY-NC-SA
  4.0 and are therefore not copied into this repository). For `pg_columnar`
  the empty table is switched with `ALTER TABLE hits SET ACCESS METHOD
  columnar` before loading, with the extension's defaults (zstd compression
  when built with zstd, 150,000-row stripes, 10,000-row chunk groups).
  `--pk` adds the benchmark's traditional primary key `(CounterID, EventDate,
  UserID, EventTime, WatchID)` to both tables.
- **Load.** Load time is the `COPY` alone; `VACUUM (ANALYZE)` (visibility map
  and statistics for heap, statistics for columnar) is timed separately.
  Size is `pg_total_relation_size('hits')` after that.
- **Runs.** Each query runs `--tries` times (default 3) in one session. Before
  the first run the server is restarted (empty `shared_buffers`) and every
  file of the cluster's data directory is dropped from the operating system
  page cache with `posix_fadvise(POSIX_FADV_DONTNEED)` after an `fsync`. That
  makes run 1 a **cold** run without dropping the page cache of other
  processes on the machine (the usual `echo 3 > /proc/sys/vm/drop_caches`
  needs root and hurts everything else on a shared host). Runs 2 and 3 are
  **hot**; the summary reports the best hot run. Times are measured by
  `psql`'s `\timing` (client-side, result discarded with `\o /dev/null`).
  Statements over `--timeout` (default 600 s) count as failed (`null`).
- **Server settings.** [`postgresql.bench.conf`](postgresql.bench.conf) is
  appended to the cluster's configuration: 1 GB `shared_buffers`, 256 MB
  `work_mem`, two parallel workers per gather, defaults otherwise (JIT as
  built). Scale them with the hardware.

## How to reproduce

```sh
export BENCH_BIN=/path/to/alohadb/bin BENCH_DATA=/scratch/hits BENCH_PORT=55960
./run.sh --rows 2000000                                # streams from the dataset URL
./run.sh --source /data/hits.tsv.gz --rows 0           # full dataset from a local copy
./run.sh --engines columnar --pk --tries 5 --out results/columnar-pk
```

Outputs in `--out` (default `results/`): `heap.json` / `columnar.json` (one
entry per query: `[run1, run2, run3]` in seconds, plus `load_time`,
`data_size`, row count, machine, and `pg_columnar_info()` for columnar),
the raw per-query timings (`*.tsv`) and `summary.md`, written by
[`summarize.py`](summarize.py).

## Dataset licence

The `hits` dataset (anonymized web-analytics traffic) and the benchmark's
table definition and queries are published in the benchmark repository,
<https://github.com/ClickHouse/ClickBench>, under the Creative Commons
Attribution-NonCommercial-ShareAlike 4.0 International licence
(CC BY-NC-SA 4.0). Data: <https://datasets.clickhouse.com/hits_compatible/hits.tsv.gz>.
Neither is redistributed here; the runner downloads them.

## Results of the included run

Scale: the **first 2,000,000 rows** (2 % of the dataset, 1.55 GB of TSV) of
the public dataset; default settings of the runner (no primary key, 3 runs
per query with a cold first run). Machine: the project's shared 2 vCPU /
7.5 GiB x86-64 server with a virtual disk, AlohaDB 21.7, benchmark niced
(`nice 10`, `ionice -c2 -n7`) while the server kept serving mail and web
sites (load average 1.5–4 during the queries, recorded in the JSON files).
At this scale both tables fit in memory, so cold runs mostly measure reading
from the virtual disk and hot runs CPU. Full table:
[`results/hits-2m/summary.md`](results/hits-2m/summary.md); raw:
`results/hits-2m/{heap,columnar}.json`.

| | heap | pg_columnar |
|---|---:|---:|
| Load (`COPY` 2 M rows), s | 18.7 | 32.7 |
| `VACUUM (ANALYZE)`, s | 5.7 | 8.6 |
| Table size | 1,410 MiB | 185 MiB (zstd, ratio 6.7) |
| 43 queries cold, total / geometric mean | 65.9 s / 1.38 s | 39.0 s / 0.58 s |
| 43 queries hot (best of runs 2–3), total / geometric mean | 52.3 s / 1.03 s | 34.6 s / 0.48 s |

- `pg_columnar` is 7.6x smaller and 2.1x faster by geometric mean of the hot
  runs (2.4x cold; 1.5x by total time). Loading is 1.7x slower (compression).
- The largest gains are on queries that read a few narrow columns or can skip
  chunk groups: the point filter Q20 (`UserID = …`, 14x, chunk-group min/max
  skipping), the counter-62 reports Q38, Q39 and Q41–Q43 (5–8x), and the counts and top-N
  group-bys over one or two columns (Q1–Q3, Q7–Q8, Q11–Q13, Q25–Q27: 2.3–3.4x).
- Heap is faster on Q24 (`SELECT *` of all 105 columns, ordered: 0.3x) and
  about even on Q9 (`COUNT(DISTINCT UserID)` per region: 0.9x). High-cardinality
  group-bys (Q17–Q19, Q33–Q35) and the regular-expression query Q29 (7 s, CPU
  bound) gain only 1.1–1.5x: aggregation, not scanning, dominates them.
- On 2 vCPUs parallel query is limited to two workers; on a larger machine both
  engines scale, and the columnar scan additionally reads less from disk once
  the data no longer fits in memory.

An earlier run of the same benchmark on the same day, while other build jobs
kept the load average at 6.5–10, was 2.9–4.1x slower (heap load 215 s;
hot geometric means 4.2 s heap and 1.4 s columnar). That run is not
included; it shows how sensitive these timings are to other load on the
machine.

## Parquet variant (`--engines parquet`)

`--engines heap,columnar,parquet` adds a third engine: the rows are loaded
into a heap table, written to one zstd-compressed Parquet file with
`write_parquet()` (row groups of 131,072 rows, pages of at most 20,000 rows,
page indexes), the heap table is dropped, and `hits` becomes a foreign table
of `pg_parquetio`'s typed `parquetio` wrapper (`IMPORT FOREIGN SCHEMA`;
`ANALYZE` replaces `VACUUM ANALYZE`). The Parquet file lives in
`BENCH_PARQUET_DIR` (default `$BENCH_DATA.parquet`) and is evicted from the
page cache before cold runs like the data directory. After the timed runs
every query runs once more under `EXPLAIN ANALYZE` to record the row groups
and pages the scan skipped (`parquet-skipping.tsv`, `parquet_skipping` in
`parquet.json`).

Results in [`results/hits-2m-parquet`](results/hits-2m-parquet/summary.md)
(same 2 M rows and machine as above, AlohaDB 21.9 release build, all three
engines in one run, cold first run + 2 hot runs):

| | heap | pg_columnar | Parquet (parquetio FDW) |
|---|---:|---:|---:|
| Size | 1,410 MiB | 185 MiB | 192 MiB (file) |
| 43 queries, cold | 52.4 s, geomean 1.095 s | 32.2 s, geomean 0.490 s | 28.9 s, geomean 0.411 s |
| 43 queries, hot | 45.8 s, geomean 0.921 s | 28.2 s, geomean 0.407 s | 25.2 s, geomean 0.330 s |

Row-group statistics skip 6 of 16 row groups for the counter-62 queries
(Q37–Q43; the counter's rows start about 0.6 M rows into the file) and 2 for
Q20; late materialization skips 1,794 pages of the other 104 columns in Q24
(`SELECT *` with a `LIKE` filter), which is still the Parquet engine's worst
query (1.5 s hot vs 0.67 s for heap) because every column of the matching
rows must be decoded. Q30 (0.9x) is the other query where heap wins.
