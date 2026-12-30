# Ingestion and transform benchmarks: Python vs Go vs Java vs TypeScript task SDKs

Two **ingestion** sinks, each measured with n=6 per language and dataset size:

- **Sink 1, Postgres → Postgres** (`COPY`→`COPY`): Postgres sets the pace. **1M → Go,
  10M → Java** (least CPU). This is the `auto` default of `orders_elt_pipeline`.
- **Sink 2, Postgres → RustFS** (gzip + S3 multipart): compression sets the pace. **1M → TypeScript,
  10M → TypeScript** (lowest time and CPU; Go uses the least memory). [Jump to Sink 2](#sink-2-postgres--rustfs-s3).

Plus a separate **transform** benchmark that runs the same keep-filter +
`fct_orders_daily` aggregate natively in each language (and as Postgres SQL):
[Jump to transform](#transform-benchmark-native-fct_orders_daily). That scenario
does **not** change the `auto` ingestion mapping above.

Every figure here comes from runs in this repo. Ingestion raw data is
[results/bench_raw.jsonl](results/bench_raw.jsonl); transform raw data is
[results/transform/bench_raw.jsonl](results/transform/bench_raw.jsonl).

## What was measured

**The job.** An extract-load from `src.orders_{1m,10m}` (Postgres) to `raw.bench_<lang>` (same
Postgres), implemented once per language as an Airflow task. Each implementation:

1. reads the Airflow connection `pg_warehouse` through its SDK client and opens two connections;
2. `BEGIN; TRUNCATE target`;
3. streams `COPY src TO STDOUT` → per-row step → `COPY target FROM STDIN`;
4. `COMMIT`, then returns one dict (row_count, batch_id, timings, memory) as its return-value XCom.

The per-row step is the same everywhere: check that the row has 8 tab-separated fields, append
`\t<batch_id>`, count the row. Output goes to the target in ~1 MiB writes.

| lang | how it runs in Airflow | driver |
|---|---|---|
| python | plain `@task` (Task SDK task runner) | psycopg 3.3.6 `cursor.copy()` |
| go | `@task.stub(queue="golang")` → ExecutableCoordinator → Go SDK v1.0.0 bundle | pgx v5.13.0 `PgConn().CopyTo/CopyFrom` + `io.Pipe` |
| java | `@task.stub(queue="java")` → JavaCoordinator → JRE 17.0.21.1, airflow-sdk 1.0.0 | pgJDBC 42.7.8 `CopyManager` (`readFromCopy`/`writeToCopy`) |
| ts | `@task.stub(queue="typescript")` → NodeCoordinator → Node 22.24.0, ts-sdk 1.0.0 | pg 8 + pg-copy-streams 7, `stream.pipeline` |

Code: [elt_common/ingest_python.py](dags/elt_common/ingest_python.py),
[handlers/go/ingest.go](handlers/go/ingest.go),
[handlers/java/.../IngestTask.java](handlers/java/src/main/java/demo/IngestTask.java),
[handlers/ts/src/main.ts](handlers/ts/src/main.ts).

**The harness.** The [`ingest_bench`](dags/ingest_bench.py) Dag runs one language per Dag run,
chosen by the `lang` param: `noop_<lang>` → `ingest_<lang>` → `record` → `cleanup`.
`max_active_runs=1`, so no two measured tasks ever overlap. [bench/run_bench.py](bench/run_bench.py)
triggers the runs through the REST API:

- one **warm-up** run per table (excluded from the stats), so the source table is in the page cache;
- then the repetitions, with the language order **rotated each round** (round *r* starts
  with language *r*), so no language is always first or last after a checkpoint or cleanup.

**Metrics, kept separate as asked:**

| metric | source | what it isolates |
|---|---|---|
| **noop e2e** | `noop_<lang>`: TI `queued_when → end_date` | **startup overhead**: executor pickup + process spawn + runtime init + SDK handshake + XCom push, with no work |
| process age at handler start | inside the process: `/proc/self/stat` starttime vs `/proc/uptime` | the in-process share of startup (exec → handler entry) |
| **handler** | wall clock inside the handler | **throughput** part: connect, TRUNCATE, COPY→step→COPY, COMMIT |
| task e2e | `ingest_<lang>`: TI `queued_when → end_date` | what a Dag run actually pays for the task |
| overhead | task e2e − handler | everything around the work, on a real task |
| rows/s | row_count / handler | |
| **CPU** | `/proc/self/stat` utime+stime, handler end − handler start | CPU the language spent on the job (Postgres server CPU is not included) |
| **peak RSS** | `/proc/self/status` VmHWM at handler end | whole task process, runtime included |

Every language reads the `/proc` metrics the same way. Why `queued_when → end_date` and not
the TI "duration": for a stub task, Airflow stamps `start_date` partway through spawning the
process. A Java no-op's own process had been alive 0.48 s (median) when the handler started,
yet its TI duration was only 0.29 s. TI duration is reported alongside, but it understates
startup.

**Environment.** Linux x86_64 host (Intel Xeon, 8 CPUs, 15 GiB RAM, kernel 6.12.115), Docker
Engine 26.1.5. Airflow 3.4.1 (apache/airflow:3.4.1-python3.12), LocalExecutor. The earlier
Airflow 3.4.0 runs were measured on an Apple M4 with Docker Desktop, so old and new numbers
come from different hardware; the 3.4.0 results are kept under
[results/airflow-3.4.0/](results/airflow-3.4.0/).
Tasks run in the scheduler container. Postgres 17 for both the source and the target, in a
separate container (`shared_buffers=1GB`, `max_wal_size=8GB`). Data comes from
[sql/seed.sql](sql/seed.sql) with `setseed(0.42)`: 1M rows = 101 MB of COPY text, 10M rows =
1.02 GB of COPY text (1,302 MB on disk).

**Commands used** (2026-12-30, 05:41–05:53 UTC):

```bash
just up
```

```bash
just seed
```

```bash
REPEATS=6 just bench
```

One batch, **n = 6 per language and table** (48 measured runs, 2 warm-ups, 0 failures).
The earlier 3.4.0 measurement reached n = 6 in two batches (reps 1–3, then reps 4–6 with
`--rep-start 4`); the driver, rotation and metrics are the same.

## Sink 1 results: Postgres → Postgres

Each cell is the **median [min–max]** over n runs.

Source: `results/bench_raw.jsonl` — 48 successful measured runs, 0 failed, 2 warm-up runs excluded.

### orders_1m

| lang | n | task e2e (s) | handler (s) | overhead (s) | rows/s | CPU in handler (s) | peak RSS (MB) |
|---|---|---|---|---|---|---|---|
| python | 6 | 1.96 [1.86–2.06] | 1.65 [1.54–1.68] | 0.32 [0.29–0.42] | 607,355 [594,319–648,769] | 1.38 [1.32–1.43] | 177 [176–186] |
| go | 6 | 1.82 [1.67–2.00] | 1.63 [1.56–1.73] | 0.18 [0.07–0.39] | 613,018 [577,469–640,900] | 0.92 [0.86–0.97] | 17 [17–17] |
| java | 6 | 2.46 [2.29–2.68] | 1.83 [1.71–1.91] | 0.70 [0.48–0.82] | 545,492 [524,435–586,626] | 1.19 [1.10–1.25] | 204 [195–210] |
| ts | 6 | 2.02 [1.94–2.13] | 1.62 [1.60–1.75] | 0.41 [0.19–0.45] | 615,694 [572,771–623,736] | 0.73 [0.68–0.98] | 110 [107–112] |

### orders_10m

| lang | n | task e2e (s) | handler (s) | overhead (s) | rows/s | CPU in handler (s) | peak RSS (MB) |
|---|---|---|---|---|---|---|---|
| python | 6 | 14.74 [14.34–16.21] | 14.45 [14.06–15.93] | 0.28 [0.27–0.31] | 692,215 [627,909–711,010] | 13.28 [12.99–13.86] | 185 [185–186] |
| go | 6 | 14.54 [14.18–15.58] | 14.44 [14.11–15.28] | 0.08 [0.07–0.30] | 692,381 [654,615–708,557] | 9.37 [8.55–9.85] | 17 [16–17] |
| java | 6 | 15.08 [14.65–16.71] | 14.53 [14.15–16.19] | 0.52 [0.50–0.59] | 688,234 [617,831–706,773] | 3.62 [3.26–3.70] | 246 [241–249] |
| ts | 6 | 14.55 [14.12–15.45] | 14.36 [13.94–15.25] | 0.19 [0.18–0.38] | 696,439 [655,657–717,317] | 7.08 [5.60–7.41] | 135 [113–145] |

### Startup cost (noop task, all tables pooled)

| lang | n | noop e2e (s) | noop TI duration (s) | process age at handler start (s) | noop process CPU total (s) | noop peak RSS (MB) |
|---|---|---|---|---|---|---|
| python | 12 | 0.22 [0.21–0.33] | 0.21 [0.19–0.23] | 0.13 [0.12–0.15] | 0.10 [0.09–0.12] | 176 [171–180] |
| go | 12 | 0.17 [0.05–0.38] | 0.08 [0.03–0.15] | 0.08 [0.04–0.14] | 0.00 [0.00–0.00] | 13 [13–13] |
| java | 12 | 0.53 [0.48–0.86] | 0.29 [0.28–0.41] | 0.48 [0.43–0.61] | 0.85 [0.82–0.88] | 88 [87–91] |
| ts | 12 | 0.31 [0.18–0.44] | 0.09 [0.03–0.15] | 0.23 [0.16–0.30] | 0.13 [0.12–0.15] | 71 [70–71] |

## Reading the numbers

**1. Throughput doesn't separate the languages; Postgres does.** At 10M rows the handler
medians are 14.36–14.53 s and every language's range lies within 13.94–16.19 s. The gap
*between* languages is far smaller than the spread, so no language is faster at moving
rows with n=6. That's expected for COPY→COPY: the server parses, checks and writes 1 GB on
both sides, and every client mostly waits on sockets.

**2. CPU separates them clearly** (10M, CPU inside the handler, median):

| python | go | java | ts |
|---|---|---|---|
| 13.28 s | 9.37 s | **3.62 s** | 7.08 s |

Python's CPU (13.28 s) is close to its handler wall time (14.45 s). It runs one core flat out,
so it is already at its limit. Any heavier per-row logic (parsing, hashing, type coercion)
would make Python the bottleneck before Postgres is. Java's JIT-compiled byte loop over
pgJDBC's per-row buffers is the cheapest. Go spends more than Java here. I didn't profile it,
but the obvious candidates are the two `io.Pipe` copies plus pgx's own buffering.

**3. Memory separates them clearly** (peak RSS of the whole task process, 10M):
Go **17 MB**, TS 135 MB, Python 185 MB, Java 246 MB. Memory is flat between 1M and 10M for
every language, so all four stream. The figures are runtime baseline plus buffers (compare
the no-op RSS: Go 13 / TS 71 / Java 88 / Python 176 MB). Python's figure includes Airflow itself, because the
task runs in the Task SDK's task process.

**4. Startup separates them, and only matters for small jobs** (no-op, queued→end, median):
Go 0.17 s, Python 0.22 s, TS 0.31 s, **Java 0.53 s**. Inside the process, the JVM needs
0.48 s from exec to handler and burns 0.85 s of CPU just starting. The others need 0.08–0.23 s.
On a real ingest task the overhead (task e2e − handler) shows the same order. Medians at
1M / 10M: Go 0.18 / 0.08 s, TS 0.41 / 0.19 s, Python 0.32 / 0.28 s, Java 0.70 / 0.52 s.

## Decision

The trade-off is startup cost against CPU efficiency. Wall time doesn't decide it.

| dataset | winner | why (from the tables above) |
|---|---|---|
| **1M rows** | **Go** | Lowest median task time (1.82 s vs 1.96–2.46 s). Lowest per-task overhead (0.18 s vs Java 0.70 s). 17 MB peak RSS vs 110–204 MB. CPU 0.92 s, close to TS (0.73 s). |
| **10M rows** | **Java** | Wall time tied (medians 14.54–15.08 s; Java's 15.08 s is the highest, within the overlap of the ranges). Least CPU by far: 3.62 s vs TS 7.08 s, Go 9.37 s, Python 13.28 s. Its per-task overhead (0.52 s median at 10M, vs 0.08 s for Go) is a small share of a ~15 s task. Costs more RAM than Go (246 MB vs 17 MB). |

**Python** is never the pick. It ties on wall time today but uses the most CPU and memory,
and it has no headroom for heavier per-row work. **TS** is a reasonable middle ground (low
startup, mid CPU) but wins neither size.

Where the call could flip:
- **Many concurrent ingests on one worker, memory-bound**: Go at every size (17 MB vs 246 MB per task).
- **CPU-bound worker or heavier per-row transforms**: Java from ~1M rows up.
- **Many tiny tasks** (≪1M rows, seconds or less): Go or TS. JVM startup would dominate.

**How it's wired:** `orders_elt_pipeline`'s `ingest_language` param defaults to `auto`
(env `INGEST_LANGUAGE`). `auto` maps `orders_1m → go` and `orders_10m → java`
([dags/elt_common/__init__.py](dags/elt_common/__init__.py)). Any language can be forced per
run (`INGEST_LANG=ts just run`) or per deployment (`INGEST_LANGUAGE=go`).

## Sink 2: Postgres → RustFS (S3)

The same comparison with an object store as the sink, run with the
[`ingest_bench_s3`](dags/ingest_bench_s3.py) Dag.

**The job.** `COPY src TO STDOUT` → the same per-row step → gzip **level 6** → **one object**
per run, uploaded as **sequential 8 MiB multipart parts** (no parallel uploads in any
language) → `CompleteMultipartUpload` (abort on error). The AWS SDKs' default extra upload
checksums are set to `WHEN_REQUIRED` in all four, so no SDK does extra hashing.
`verify_object` (not timed) reads each object back, decompresses it, and checks the row
count, the byte count, and that every row ends with the batch id. It passed on every run.

| lang | S3 client | gzip implementation |
|---|---|---|
| python | boto3 1.43.117 | `zlib.compressobj(6, wbits=31)`: system zlib |
| go | aws-sdk-go-v2 s3 v1.115.0 | stdlib `compress/gzip`: **pure Go** |
| java | AWS SDK v2 2.59.3 (`url-connection-client`, Netty/Apache excluded) | `GZIPOutputStream`, level 6: system zlib |
| ts | @aws-sdk/client-s3 3.1171.0 | `zlib.createGzip({level: 6})`: **Node's bundled Chromium zlib** |

Code: [ingest_s3_python.py](dags/elt_common/ingest_s3_python.py),
[ingest_s3.go](handlers/go/ingest_s3.go),
[IngestS3Task.java](handlers/java/src/main/java/demo/IngestS3Task.java),
[main.ts](handlers/ts/src/main.ts) (`ingestS3`).

**RustFS.** The stack runs RustFS 1.1.0 (`rustfs/rustfs:1.1.0`), in the same Docker host, with a
named volume. The S3 sink moved from MinIO to RustFS 1.1.0 because the MinIO community edition
is archived, so the S3 numbers below are not comparable with the earlier MinIO numbers, which
stay in git history (and under [results/airflow-3.4.0/s3/](results/airflow-3.4.0/s3/)).

**Command** (2026-12-30, 06:11–06:43 UTC), n = 6 per language and table in one batch, one
warm-up per table:

```bash
REPEATS=6 just bench-s3
```

Raw data: [results/s3/bench_raw.jsonl](results/s3/bench_raw.jsonl). Every run:
[results/s3/bench_runs.md](results/s3/bench_runs.md).

Source: `results/s3/bench_raw.jsonl` — 48 successful measured runs, 0 failed, 2 warm-up runs excluded.

### orders_1m

| lang | n | task e2e (s) | handler (s) | overhead (s) | rows/s | CPU in handler (s) | peak RSS (MB) | gzip output (MB) |
|---|---|---|---|---|---|---|---|---|
| python | 6 | 5.77 [5.75–6.08] | 5.34 [5.29–5.59] | 0.46 [0.43–0.50] | 187,328 [178,936–188,851] | 5.16 [5.10–5.40] | 232 [225–233] | 42.6 [42.6–42.6] |
| go | 6 | 5.51 [5.34–5.83] | 5.35 [5.27–5.51] | 0.09 [0.07–0.31] | 186,988 [181,333–189,757] | 5.24 [5.18–5.47] | 28 [27–28] | 39.9 [39.9–39.9] |
| java | 6 | 6.34 [6.25–6.50] | 5.77 [5.72–5.83] | 0.53 [0.51–0.74] | 173,417 [171,640–174,855] | 6.94 [6.82–7.27] | 241 [185–264] | 42.6 [42.6–42.6] |
| ts | 6 | 4.23 [3.96–4.42] | 3.87 [3.77–4.23] | 0.30 [0.19–0.42] | 258,315 [236,585–265,123] | 4.44 [4.23–4.61] | 136 [134–138] | 40.8 [40.8–40.8] |

### orders_10m

| lang | n | task e2e (s) | handler (s) | overhead (s) | rows/s | CPU in handler (s) | peak RSS (MB) | gzip output (MB) |
|---|---|---|---|---|---|---|---|---|
| python | 6 | 53.45 [53.20–54.05] | 53.02 [52.76–53.60] | 0.45 [0.40–0.49] | 188,600 [186,552–189,540] | 51.30 [51.03–51.80] | 238 [227–238] | 425.9 [425.9–425.9] |
| go | 6 | 52.81 [52.08–54.46] | 52.72 [52.02–54.37] | 0.08 [0.07–0.10] | 189,696 [183,911–192,244] | 51.99 [51.59–53.58] | 30 [29–30] | 398.9 [398.9–398.9] |
| java | 6 | 51.66 [51.01–52.79] | 51.16 [50.53–52.25] | 0.50 [0.49–0.56] | 195,479 [191,380–197,914] | 52.11 [51.55–53.27] | 248 [189–362] | 425.9 [425.8–425.9] |
| ts | 6 | 36.88 [36.37–37.78] | 36.69 [36.19–37.59] | 0.19 [0.18–0.19] | 272,550 [265,994–276,351] | 41.11 [40.46–41.83] | 165 [155–167] | 408.3 [408.2–408.3] |

### Startup cost (noop task, all tables pooled)

| lang | n | noop e2e (s) | noop TI duration (s) | process age at handler start (s) | noop process CPU total (s) | noop peak RSS (MB) |
|---|---|---|---|---|---|---|
| python | 12 | 0.28 [0.26–0.31] | 0.26 [0.25–0.30] | 0.18 [0.16–0.22] | 0.15 [0.14–0.19] | 184 [179–187] |
| go | 12 | 0.16 [0.06–0.29] | 0.08 [0.03–0.13] | 0.08 [0.03–0.13] | 0.00 [0.00–0.00] | 13 [13–13] |
| java | 12 | 0.62 [0.46–0.73] | 0.34 [0.27–0.41] | 0.52 [0.42–0.58] | 0.86 [0.82–0.91] | 91 [87–92] |
| ts | 12 | 0.30 [0.18–0.41] | 0.08 [0.04–0.14] | 0.22 [0.17–0.27] | 0.13 [0.12–0.14] | 71 [70–71] |

### Reading the S3 numbers

**1. The bottleneck moved from Postgres to the client.** In every language, handler CPU is
close to handler wall time (10M: 41.11–52.11 s of CPU for 36.69–53.02 s of wall). Gzip
level 6 is the work, and it runs on one core in all four implementations. Java's CPU lead
from the Postgres sink (3.62 s vs 9.37 s for Go) disappears here (52.11 s vs 51.99 s):
compression swamps the per-row loop.

**2. Time-to-finish now separates TypeScript from the rest.**
- **1M:** TS has the lowest median task time (4.23 s), and its whole range (3.96–4.42 s) is
  below every other language's range (Go 5.34–5.83 s, Python 5.75–6.08 s, Java 6.25–6.50 s).
- **10M:** TS has the lowest median (36.88 s, range 36.37–37.78 s), well below Java
  (51.66 s), Go (52.81 s) and Python (53.45 s), with no overlap.

**3. The gzip library is part of the result.** The same 1.02 GB of input compressed to
398.9 MB with Go's pure-Go gzip, 408.3 MB with Node's zlib fork, and 425.9 MB with system
zlib (Python, Java). They give different compressed sizes at the same nominal level, and
they cost different amounts of CPU. A faster library (e.g. `klauspost/compress` for Go,
zlib-ng or ISA-L for Python) or parallel gzip would likely change the ranking more than the
language does. That is **untested**.

**4. Memory and per-task overhead keep the same order as in the Postgres sink.** Peak RSS at
10M: Go 30 MB, TS 165 MB, Python 238 MB, Java 248 MB. Overhead (task e2e − handler) at 10M:
Go 0.08 s, TS 0.19 s, Python 0.45 s, Java 0.50 s.

### S3 decision

| dataset | winner | why |
|---|---|---|
| **1M rows** | **TypeScript** | Lowest median task time (4.23 s) and least CPU (4.44 s). Its whole range is below every other language's. Go uses much less memory (28 MB vs 136 MB). |
| **10M rows** | **TypeScript** | Lowest median task time (36.88 s vs 51.66–53.45 s) and least CPU (41.11 s vs 51.30–52.11 s), with no overlap in task time. Go still uses the least memory (30 MB vs 165 MB) and has the lowest overhead (0.08 s). |

The `auto` mapping in `orders_elt_pipeline` is still the **Postgres-sink** decision, because
dbt reads `raw.orders` in Postgres. The S3 sink exists only in the benchmark Dag. Feeding dbt
from RustFS would need a load step (or an engine like DuckDB) that this repo doesn't have.

### Startup moved when the bundles grew

This section records the earlier Airflow 3.4.0 session (2026-11-18, MinIO as the S3 sink); it
was not re-run for 3.4.1. Its raw data is under
[results/airflow-3.4.0/](results/airflow-3.4.0/).

The no-op startup in the S3 run was higher than in the Postgres run for every language. To
check whether that was the Dag or the build, I re-ran the **unchanged Postgres bench Dag**
with the **new** bundles: 3 rounds on 1M rows, then 3 more with MinIO stopped to rule out
contention.

```bash
python3 bench/run_bench.py --dag ingest_bench --repeats 3 --langs python,go,java,ts --tables orders_1m --no-warmup --out results/startup_recheck.jsonl
```

```bash
docker compose stop minio
```

```bash
python3 bench/run_bench.py --dag ingest_bench --repeats 3 --langs python,go,java,ts --tables orders_1m --no-warmup --out results/startup_recheck_nominio.jsonl
```

```bash
docker compose start minio
```

No-op medians, process age at handler start (s) / peak RSS (MB):

| | bundles | python | go | java | ts |
|---|---|---|---|---|---|
| Postgres bench, first session (n=12) | Go 9.9 MB binary, 24 JARs, 203 KB `.mjs` | 0.12 / 175 | 0.03 / 11 | 0.41 / 86 | 0.14 / 51 |
| Postgres bench, new bundles (n=3) | + AWS SDKs: 55 JARs, 840 KB `.mjs` | 0.48 / 90 | 0.05 / 13 | 0.55 / 90 | 0.29 / 71 |
| same, MinIO stopped (n=3) | same | 0.26 / 86 | 0.08 / 12 | 0.53 / 89 | 0.29 / 71 |
| S3 bench (n=12) | same | 0.42 / 94 | 0.07 / 13 | 0.58 / 90 | 0.38 / 71 |

- **Java and TS**: about +0.13 s and +0.15 s to reach the handler, with the Dag unchanged and
  MinIO ruled out. TS's memory baseline rose from 51 to 71 MB, which is deterministic. The
  bundle growth is the likely cause. The containers were also recreated between sessions, so
  this isn't a controlled A/B test, and n=3 is small.
- **Python** changed in a way bundle size can't explain: memory fell (175 → ~90 MB) while
  process age rose. The Python task process apparently started differently after the
  containers were recreated. **I didn't find the cause.** As a consequence, Python's peak RSS
  in the first Postgres session (175–208 MB) and in the S3 session (~147 MB) can't be compared.
- The Postgres-sink startup table above was measured with the **old** bundles. With the
  current bundles, Java and TS start ~0.15 s slower than shown there.

This is the kind of regression nobody notices without a benchmark: adding a dependency to one
task made every task of that language start slower.

## End-to-end pipeline runs

`orders_elt_pipeline` was run with `auto` on both tables (2026-12-30, Airflow 3.4.1). These
were run on their own, not as benchmark measurements: run once, with dbt on the same box.

```bash
TABLE=orders_1m just run
```

```bash
TABLE=orders_10m just run
```

| run_id | param → picked | ingest handler (s) | source = raw = stg_orders = Σ fct_orders_daily |
|---|---|---|---|
| manual__2026-12-30T06:44:12.448303+00:00 | auto/orders_1m → **go** | 1.449 | 1,000,000 (all equal) |
| manual__2026-12-30T06:45:16.965510+00:00 | auto/orders_10m → **java** | 14.285 | 10,000,000 (all equal) |

Both runs succeeded, including Cosmos `dbt.stg_orders.{run,test}`,
`dbt.fct_orders_daily.{run,test}` and `validate_row_counts`. The Python run's 241 MB RSS and
0.50 s process age (vs 0.12 s in the bench) are real. In this Dag the Python task process
re-parses a Dag file that imports Cosmos. That's a cost the stub languages don't pay.

## Caveats, and what was not done

- **The rep-1 outlier at 10M (earlier 3.4.0 runs on the Apple M4).** All four languages took 18–21 s in round 1 against ~11–14 s
  afterwards. Postgres logged a WAL-triggered checkpoint from 04:46:08 to 04:47:36, writing
  22,512 buffers (17% of shared_buffers). It overlaps the Python, Go and Java rep-1 runs.
  TS rep 1 (04:47:59–04:48:18) overlapped a checkpoint that wrote only 6 buffers, so that run
  is unexplained. Insert-triggered autovacuum on `src.orders_10m` had finished at 04:40:50,
  before any run. Checkpoints also happened during later rounds without a comparable slowdown.
  I report these runs and don't exclude them. Medians are robust to them, and the min–max
  ranges show them.
- **n=6 cannot resolve wall-time differences of ~10%** at this variance, which is why the
  decision rests on CPU, memory and startup.
- **One machine, a Linux x86_64 Docker host** (the earlier 3.4.0 runs: Docker Desktop on
  macOS), with client and server on the same host and no
  network latency. Over a real network, client CPU matters even less and server/network
  matters more.
- **Two sinks, one source.** Postgres → Postgres and Postgres → RustFS (gzip TSV, one object).
  No Parquet, no other sources, and no Airflow transfer operators (e.g. `SqlToS3Operator`)
  as contenders. Every contender is hand-written code.
- **JVM defaults.** No `-Xmx`, GC, CDS or AppCDS tuning. AppCDS or CRaC could cut Java's
  0.48 s exec-to-handler time. Go was built with `-trimpath -ldflags="-s -w"`.
- **Implementations were tuned to parity, not to the limit.** The TS handler was first
  measured pushing one buffer per row (3.19 s handler at 1M in a smoke run). It was changed
  to 1 MiB batching like the others before any benchmark run (smoke data:
  [results/airflow-3.4.0/smoke.jsonl](results/airflow-3.4.0/smoke.jsonl), [results/airflow-3.4.0/smoke2.jsonl](results/airflow-3.4.0/smoke2.jsonl),
  not used in the tables).
- Postgres server CPU is not in the CPU column. It is the same work for every language.

## Transform benchmark: native fct_orders_daily

The ingestion per-row step is intentionally trivial, so those results mostly
measure Postgres (or gzip). This scenario asks each language to do real work:
stream `COPY` text, parse and type each row, clean it, drop invalids, and
aggregate to the grain of `fct_orders_daily` with **integer cents** (exact).

**Source data.** Separate tables `src.orders_{1m,10m}_xform` — a copy of the
clean seed plus **1000 deterministic invalid rows** (bad status, amount ≤ 0,
non-alpha currency, empty country). Existing `src.orders_*` and the ingestion
benchmarks are unchanged. `just seed-transform` builds the xform tables.

**Keep-filter** (identical in the four handlers and in
`dbt/orders/models/transform_bench/`):

- exactly 8 tab-separated fields;
- `order_id` / `customer_id` positive integers;
- `order_ts` starts with `YYYY-MM-DD`;
- `status` ∈ {placed, paid, shipped, delivered, returned, cancelled};
- `amount` is `numeric(12,2)` text with scale 2 and `amount_cents > 0`;
- `upper(trim(currency))` is three letters;
- `country` non-empty and not `\N`.

**How it runs.** Dag [`transform_bench`](dags/transform_bench.py):
`noop_<lang>` → `transform_<lang>` → `validate` → `record` → `cleanup`.
Handlers stream `COPY … TO STDOUT` into an in-memory aggregate (no full-buffer
of source rows), then `COPY` the mart. Phases: **transform** (stream + parse +
aggregate; read is fused) and **write**. `validate` rebuilds
`analytics.bench_mart_ref` with the same SQL the dbt models define (it does not
run `dbt`) and checks an exact set match plus matching `rows_dropped`.

**Postgres SQL reference.** `lang=postgres` runs that SQL in the warehouse via
psycopg (not `dbt run`). The timed work is a **single pass**: `TRUNCATE` the
mart, one `INSERT … SELECT` that filters and aggregates the source, and the
commit. `rows_in` and `rows_dropped` are counted in one scan before the timer
starts, and the mart totals are read after it stops. Because that pass also
writes the mart, the Postgres time is compared with the SDK **handler** time
(transform + write), not with the transform phase alone. An earlier version of
this reference scanned the source three times inside the timer (count, dropped
count, insert); those numbers are not comparable with the ones below.
Postgres CPU and peak RSS are reported as n/a, because only the Python client
process is measured, not the database server.

**EXPLAIN.** With the default `work_mem=4MB`, the 10M insert uses a
partitioned `HashAggregate` (64 planned partitions, 65 batches, about 324 MB of
temp files) and the 1M insert sorts with an external merge (about 35 MB on
disk). The currency regex is a plain per-row filter and nothing else in the
plan stood out. Raising `work_mem` removed the spilling but did not make the
10M statement faster in a single check (17.9 s in memory vs 16.0 s spilling),
so the reference keeps the default settings.

**Sample size.** n=6 per language at both 1M and 10M. Language order rotates
each repetition (interleaved). One warm-up per size is excluded. All 60
measured runs succeeded. Raw:
[results/transform/bench_raw.jsonl](results/transform/bench_raw.jsonl).

**Hardware** (2026-12-30): Linux x86_64, Intel Xeon, **8 CPUs**, 15 GiB RAM,
kernel 6.12.115, Docker Engine 29.1.4 — the same machine as the ingestion
runs. Airflow 3.4.1 in compose (LocalExecutor); tasks in the scheduler
container; Postgres 17 warehouse (`shared_buffers=1GB`, `work_mem=4MB`). The
earlier transform numbers were measured on a 4-CPU VM and are replaced here.
Other work on the shared machine was light during this run (load average
about 2–3).

**Commands:**

```bash
just up
just seed-transform
REPEATS=6 XFORM_TABLES=orders_1m_xform just bench-transform
REPEATS=6 XFORM_TABLES=orders_10m_xform just bench-transform
```

### Transform results

Each cell is median [min–max]. Bold = lowest value among the four SDK
languages, only where its min–max range does not overlap the next language's.

| size | metric | python | go | java | ts | postgres SQL |
|---|---|---|---|---|---|---|
| 1M (n=6) | transform (s) | 3.73 [3.56–4.02] | **0.60 [0.58–0.68]** | 0.97 [0.84–1.22] | 2.19 [2.06–2.31] | — |
| 1M (n=6) | handler, transform + write (s) | 3.89 [3.71–4.18] | **0.73 [0.71–0.82]** | 1.51 [1.35–1.75] | 2.38 [2.25–2.50] | 2.71 [2.60–3.06] |
| 1M (n=6) | task e2e (s) | 4.27 [4.11–4.62] | **1.01 [0.80–1.13]** | 2.11 [1.85–2.28] | 2.58 [2.45–2.91] | 3.37 [3.27–3.71] |
| 1M (n=6) | CPU (s) | 3.82 [3.65–4.11] | **0.98 [0.96–1.09]** | 2.89 [2.59–3.38] | 2.52 [2.38–2.66] | n/a |
| 1M (n=6) | peak RSS (MB) | 197 [197–209] | **42 [41–43]** | 377 [362–442] | 145 [144–145] | n/a |
| 10M (n=6) | transform (s) | 37.15 [36.22–38.39] | 5.74 [5.59–6.06] | 6.14 [5.88–6.24] | 20.45 [19.15–22.16] | — |
| 10M (n=6) | handler, transform + write (s) | 37.30 [36.37–38.54] | **5.88 [5.74–6.19]** | 6.68 [6.46–6.78] | 20.66 [19.34–22.41] | 15.02 [14.45–15.48] |
| 10M (n=6) | task e2e (s) | 37.68 [36.78–38.97] | **6.17 [5.89–6.29]** | 7.19 [6.96–7.29] | 20.86 [19.53–22.84] | 17.97 [17.24–18.31] |
| 10M (n=6) | CPU (s) | 37.19 [36.07–38.47] | 8.88 [8.54–8.95] | 8.20 [8.03–8.67] | 20.91 [19.58–22.64] | n/a |
| 10M (n=6) | peak RSS (MB) | 210 [198–210] | **42 [41–43]** | 485 [467–571] | 168 [167–169] | n/a |

The Postgres SQL column shows the single timed pass (transform + write), so it
is listed on the handler row. Its transform-only time is not separable.

Validation: all 60 measured runs (SDK and postgres) matched the SQL reference
exactly (`rows_dropped=1000`; 1M → 57,563 mart rows; 10M → 57,600 mart rows).

**Reading the numbers.** At 1M, Go is fastest on transform, handler and task
e2e time, and uses the least CPU and memory; its ranges do not overlap Java's.
At 10M, Go has the lowest median transform time (5.74 s) but its range overlaps
Java's (5.88–6.06 vs 5.88–6.24), so there is no clear winner on the transform
phase alone. On handler time (transform + write) and task e2e, Go's ranges are
below Java's. CPU at 10M overlaps between Java (8.20 s) and Go (8.88 s). Go
uses the least memory at both sizes. Java's peak RSS (median 485 MB at 10M) is
well above the others; the JVM runs with default ergonomics (initial heap about
252 MB, max heap about 4 GB, 25% of RAM) and the handlers do not keep source
rows in memory, so this is consistent with default heap growth rather than
buffering, though heap usage was not profiled directly.

Against the Postgres SQL reference on the same scope (transform + write): at
1M, Postgres (2.71 s) is slower than Go, Java and TypeScript and faster than
Python; at 10M, Postgres (15.02 s) is slower than Go and Java and faster than
TypeScript and Python. It is a reference point, not an SDK language.

**Caveats.** Transform wall includes waiting on Postgres `COPY OUT` (fused with
parse). Mart cardinality is tiny vs source rows, so write time is small.
Handlers are single-threaded stdlib (+ DB driver) only — no dataframes, no
gzip. TypeScript checks digit fields with small regex literals on each row;
Python, Go and Java do not use regex. These literals are compiled once by the
engine, and TypeScript was not changed. An earlier buffered implementation
(full COPY into memory before parse) was abandoned before this re-run; its
results are kept only in git history.

## Raw numbers, Sink 1: Postgres → Postgres (every run)

Sink 2's runs: [results/s3/bench_runs.md](results/s3/bench_runs.md).

Generated from `results/bench_raw.jsonl` (also in [results/bench_runs.md](results/bench_runs.md)).
"e2e" = TI `queued_when → end_date`.

| table | lang | rep | warm-up | noop e2e (s) | ingest e2e (s) | ingest TI duration (s) | handler (s) | rows | CPU in handler (s) | peak RSS (MB) | recorded_at (UTC) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| orders_1m | python | 0 | yes | 0.329 | 2.02 | 1.89251 | 1.623 | 1,000,000 | 1.42 | 176.348 | 05:41:31 |
| orders_1m | python | 1 |  | 0.333 | 2.065 | 1.9365 | 1.645 | 1,000,000 | 1.39 | 176.688 | 05:41:39 |
| orders_1m | go | 1 |  | 0.381 | 1.951 | 1.70567 | 1.561 | 1,000,000 | 0.92 | 17.363 | 05:41:47 |
| orders_1m | java | 1 |  | 0.864 | 2.679 | 2.26463 | 1.854 | 1,000,000 | 1.25 | 203.563 | 05:41:55 |
| orders_1m | ts | 1 |  | 0.403 | 2.025 | 1.78624 | 1.603 | 1,000,000 | 0.68 | 109.668 | 05:42:03 |
| orders_1m | go | 2 |  | 0.257 | 1.838 | 1.70151 | 1.56 | 1,000,000 | 0.92 | 17.094 | 05:42:11 |
| orders_1m | java | 2 |  | 0.695 | 2.404 | 2.10117 | 1.705 | 1,000,000 | 1.1 | 210.148 | 05:42:19 |
| orders_1m | ts | 2 |  | 0.369 | 1.997 | 1.76074 | 1.611 | 1,000,000 | 0.68 | 107.605 | 05:42:28 |
| orders_1m | python | 2 |  | 0.232 | 1.858 | 1.84709 | 1.541 | 1,000,000 | 1.36 | 176.742 | 05:42:36 |
| orders_1m | java | 3 |  | 0.702 | 2.402 | 2.21195 | 1.907 | 1,000,000 | 1.19 | 203.996 | 05:42:44 |
| orders_1m | ts | 3 |  | 0.396 | 2.06 | 1.81582 | 1.632 | 1,000,000 | 0.74 | 111.266 | 05:42:52 |
| orders_1m | python | 3 |  | 0.237 | 1.964 | 1.95399 | 1.648 | 1,000,000 | 1.42 | 176.969 | 05:43:00 |
| orders_1m | go | 3 |  | 0.307 | 2.003 | 1.85719 | 1.663 | 1,000,000 | 0.86 | 17.414 | 05:43:08 |
| orders_1m | ts | 4 |  | 0.444 | 2.131 | 1.87141 | 1.681 | 1,000,000 | 0.78 | 112.129 | 05:43:18 |
| orders_1m | python | 4 |  | 0.221 | 1.978 | 1.96721 | 1.683 | 1,000,000 | 1.43 | 178.734 | 05:43:28 |
| orders_1m | go | 4 |  | 0.269 | 1.805 | 1.78722 | 1.732 | 1,000,000 | 0.92 | 17.227 | 05:43:39 |
| orders_1m | java | 4 |  | 0.765 | 2.593 | 2.2778 | 1.865 | 1,000,000 | 1.25 | 203.891 | 05:43:47 |
| orders_1m | python | 5 |  | 0.228 | 1.961 | 1.95052 | 1.658 | 1,000,000 | 1.32 | 185.547 | 05:43:53 |
| orders_1m | go | 5 |  | 0.075 | 1.761 | 1.74399 | 1.691 | 1,000,000 | 0.97 | 17.023 | 05:44:01 |
| orders_1m | java | 5 |  | 0.483 | 2.294 | 2.10736 | 1.813 | 1,000,000 | 1.19 | 204.191 | 05:44:09 |
| orders_1m | ts | 5 |  | 0.213 | 2.022 | 1.78086 | 1.616 | 1,000,000 | 0.72 | 106.789 | 05:44:17 |
| orders_1m | go | 6 |  | 0.059 | 1.672 | 1.65486 | 1.601 | 1,000,000 | 0.93 | 17.234 | 05:44:25 |
| orders_1m | java | 6 |  | 0.497 | 2.513 | 2.19939 | 1.81 | 1,000,000 | 1.2 | 195.25 | 05:44:33 |
| orders_1m | ts | 6 |  | 0.185 | 1.936 | 1.81058 | 1.746 | 1,000,000 | 0.98 | 109.52 | 05:44:42 |
| orders_1m | python | 6 |  | 0.231 | 1.932 | 1.92131 | 1.61 | 1,000,000 | 1.34 | 175.973 | 05:44:48 |
| orders_10m | python | 0 | yes | 0.214 | 16.616 | 16.6065 | 16.34 | 10,000,000 | 13.2 | 184.961 | 05:45:10 |
| orders_10m | python | 1 |  | 0.213 | 16.214 | 16.2035 | 15.926 | 10,000,000 | 13.36 | 185 | 05:45:32 |
| orders_10m | go | 1 |  | 0.27 | 15.581 | 15.446 | 15.276 | 10,000,000 | 9.31 | 16.492 | 05:45:54 |
| orders_10m | java | 1 |  | 0.523 | 16.714 | 16.5178 | 16.186 | 10,000,000 | 3.7 | 240.695 | 05:46:17 |
| orders_10m | ts | 1 |  | 0.212 | 15.452 | 15.3167 | 15.252 | 10,000,000 | 7.25 | 112.57 | 05:46:37 |
| orders_10m | go | 2 |  | 0.069 | 14.637 | 14.6069 | 14.549 | 10,000,000 | 9.47 | 17.422 | 05:46:57 |
| orders_10m | java | 2 |  | 0.536 | 16.056 | 15.861 | 15.531 | 10,000,000 | 3.68 | 243.121 | 05:47:19 |
| orders_10m | ts | 2 |  | 0.251 | 14.517 | 14.3896 | 14.328 | 10,000,000 | 5.6 | 134.113 | 05:47:39 |
| orders_10m | python | 2 |  | 0.206 | 14.842 | 14.8282 | 14.532 | 10,000,000 | 13.86 | 185.5 | 05:48:00 |
| orders_10m | java | 3 |  | 0.576 | 15.332 | 15.1057 | 14.738 | 10,000,000 | 3.6 | 246.426 | 05:48:22 |
| orders_10m | ts | 3 |  | 0.395 | 14.801 | 14.5748 | 14.425 | 10,000,000 | 6.09 | 129.207 | 05:48:44 |
| orders_10m | python | 3 |  | 0.217 | 14.64 | 14.6296 | 14.361 | 10,000,000 | 12.99 | 185.039 | 05:49:04 |
| orders_10m | go | 3 |  | 0.066 | 14.435 | 14.4169 | 14.366 | 10,000,000 | 9.85 | 16.953 | 05:49:24 |
| orders_10m | ts | 4 |  | 0.38 | 14.588 | 14.4586 | 14.39 | 10,000,000 | 6.96 | 135.086 | 05:49:47 |
| orders_10m | python | 4 |  | 0.225 | 14.849 | 14.8384 | 14.557 | 10,000,000 | 13.79 | 185.285 | 05:50:07 |
| orders_10m | go | 4 |  | 0.273 | 14.81 | 14.6741 | 14.52 | 10,000,000 | 9.43 | 17.223 | 05:50:27 |
| orders_10m | java | 4 |  | 0.509 | 14.826 | 14.6284 | 14.327 | 10,000,000 | 3.64 | 246.215 | 05:50:47 |
| orders_10m | python | 5 |  | 0.22 | 14.634 | 14.6241 | 14.361 | 10,000,000 | 13.2 | 185.793 | 05:51:09 |
| orders_10m | go | 5 |  | 0.054 | 14.348 | 14.3321 | 14.276 | 10,000,000 | 9.24 | 17.098 | 05:51:30 |
| orders_10m | java | 5 |  | 0.481 | 14.646 | 14.4499 | 14.149 | 10,000,000 | 3.26 | 248.82 | 05:51:50 |
| orders_10m | ts | 5 |  | 0.201 | 14.12 | 13.9976 | 13.941 | 10,000,000 | 7.21 | 145.391 | 05:52:10 |
| orders_10m | go | 6 |  | 0.054 | 14.184 | 14.1689 | 14.113 | 10,000,000 | 8.55 | 17.035 | 05:52:28 |
| orders_10m | java | 6 |  | 0.512 | 14.755 | 14.5666 | 14.242 | 10,000,000 | 3.53 | 244.973 | 05:52:48 |
| orders_10m | ts | 6 |  | 0.2 | 14.195 | 14.0705 | 14.015 | 10,000,000 | 7.41 | 144.813 | 05:53:08 |
| orders_10m | python | 6 |  | 0.224 | 14.344 | 14.3338 | 14.064 | 10,000,000 | 13.07 | 184.867 | 05:53:29 |
