Source: `results/transform/bench_raw.jsonl` — 60 successful measured runs, 0 failed, 2 warm-up runs excluded.

Note: `postgres` is SQL in the warehouse for the same keep-filter + aggregate the dbt models define (wall clock of the SQL). It is a reference point, not an SDK language. SDK handlers stream COPY rows and fuse read into the transform phase. The postgres `transform` column is one timed pass (truncate + filtered aggregate insert + commit), so compare it with the SDK `handler` column (transform + write), not with `transform` alone. Postgres CPU and peak RSS are n/a: only the client process is measured.

### orders_1m_xform

| lang | n | task e2e (s) | handler (s) | transform (s) | write (s) | rows/s (transform) | dropped | CPU (s) | peak RSS (MB) |
|---|---|---|---|---|---|---|---|---|---|
| python | 6 | 4.27 [4.11–4.62] | 3.89 [3.71–4.18] | 3.73 [3.56–4.02] | 0.14 [0.13–0.16] | 268,156 [249,247–280,801] | 1,000 [1,000–1,000] | 3.82 [3.65–4.11] | 197 [197–209] |
| go | 6 | 1.01 [0.80–1.13] | 0.73 [0.71–0.82] | 0.60 [0.58–0.68] | 0.12 [0.10–0.12] | 1,682,194 [1,477,018–1,738,341] | 1,000 [1,000–1,000] | 0.98 [0.96–1.09] | 42 [41–43] |
| java | 6 | 2.11 [1.85–2.28] | 1.51 [1.35–1.75] | 0.97 [0.84–1.22] | 0.33 [0.28–0.37] | 1,030,176 [820,155–1,195,209] | 1,000 [1,000–1,000] | 2.89 [2.59–3.38] | 377 [362–442] |
| ts | 6 | 2.58 [2.45–2.91] | 2.38 [2.25–2.50] | 2.19 [2.06–2.31] | 0.15 [0.15–0.16] | 457,118 [432,622–486,278] | 1,000 [1,000–1,000] | 2.52 [2.38–2.66] | 145 [144–145] |
| postgres | 6 | 3.37 [3.27–3.71] | 2.99 [2.88–3.33] | 2.71 [2.60–3.06] | n/a | n/a | 1,000 [1,000–1,000] | n/a | n/a |

Validation: all runs matched the SQL reference (rows_in=1001000, dropped=1000, kept=1000000, mart_rows=57563).

### orders_10m_xform

| lang | n | task e2e (s) | handler (s) | transform (s) | write (s) | rows/s (transform) | dropped | CPU (s) | peak RSS (MB) |
|---|---|---|---|---|---|---|---|---|---|
| python | 6 | 37.68 [36.78–38.97] | 37.30 [36.37–38.54] | 37.15 [36.22–38.39] | 0.14 [0.13–0.15] | 269,230 [260,538–276,103] | 1,000 [1,000–1,000] | 37.19 [36.07–38.47] | 210 [198–210] |
| go | 6 | 6.17 [5.89–6.29] | 5.88 [5.74–6.19] | 5.74 [5.59–6.06] | 0.11 [0.11–0.11] | 1,742,779 [1,651,036–1,787,524] | 1,000 [1,000–1,000] | 8.88 [8.54–8.95] | 42 [41–43] |
| java | 6 | 7.19 [6.96–7.29] | 6.68 [6.46–6.78] | 6.14 [5.88–6.24] | 0.34 [0.33–0.38] | 1,628,502 [1,602,810–1,701,471] | 1,000 [1,000–1,000] | 8.20 [8.03–8.67] | 485 [467–571] |
| ts | 6 | 20.86 [19.53–22.84] | 20.66 [19.34–22.41] | 20.45 [19.15–22.16] | 0.15 [0.14–0.20] | 489,044 [451,361–522,330] | 1,000 [1,000–1,000] | 20.91 [19.58–22.64] | 168 [167–169] |
| postgres | 6 | 17.97 [17.24–18.31] | 17.54 [16.89–17.93] | 15.02 [14.45–15.48] | n/a | n/a | 1,000 [1,000–1,000] | n/a | n/a |

Validation: all runs matched the SQL reference (rows_in=10001000, dropped=1000, kept=10000000, mart_rows=57600).

### Startup cost (noop task, SDK languages only)

| lang | n | noop e2e (s) | process age at handler start (s) | noop peak RSS (MB) |
|---|---|---|---|---|
| python | 12 | 0.23 [0.22–0.26] | 0.15 [0.13–0.17] | 171 [171–181] |
| go | 12 | 0.17 [0.07–0.33] | 0.09 [0.03–0.13] | 13 [13–14] |
| java | 12 | 0.64 [0.48–0.84] | 0.54 [0.44–0.66] | 90 [87–98] |
| ts | 12 | 0.26 [0.18–0.42] | 0.23 [0.16–0.28] | 71 [71–72] |

