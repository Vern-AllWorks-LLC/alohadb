# API load: the `pg_restapi` HTTP server

An HTTP load test of the REST/RPC/auth server that `pg_restapi` runs in
background workers (`pg_restapi.workers`), with a small closed-loop load generator written with
Python's `asyncio` and no third-party packages ([`loadgen.py`](loadgen.py)).

## Method

[`setup.sql`](setup.sql) creates, in the database served by `pg_restapi`:
`items` (100,000 rows in 100 categories, readable by `anon`), `events`
(append-only, row-level security: a signed-in user inserts only rows with
`user_id = auth.uid()`), the function `bench_lookup(item_id)` (a primary-key
lookup plus a count over the item's category) and the role `bench_rpc`.
[`run.sh`](run.sh) then signs up `--users` users through `/auth/v1/signup`
(bcrypt cost 10), issues the anon key (`auth.sign_api_key('anon')`) and an API
key for `bench_rpc` (`pg_restapi_create_key`), signs one user in for an access
token, checks each endpoint once and starts the load generator.

Scenarios (one request type each):

| Scenario | Request | Auth |
|---|---|---|
| `rest_read` | `GET /rest/v1/items?id=eq.<random>&select=id,name,price,category` | anon key |
| `rest_list` | `GET /rest/v1/items?select=id,name,price&category=eq.c<random>&order=price.desc&limit=20` | anon key |
| `rest_write` | `POST /rest/v1/events` (`Prefer: return=minimal`), RLS check on insert | user access token (JWT) |
| `rpc` | `POST /rpc/bench_lookup {"item_id": <random>}` (function-call API) | API key (`ak_…`) |
| `rest_rpc` | `POST /rest/v1/rpc/bench_lookup {"item_id": <random>}` | anon key |
| `auth_signin` | `POST /auth/v1/token?grant_type=password` for a random test user | anon key |

For every scenario, with keep-alive on (one persistent connection per
client) and off (a new TCP connection and `Connection: close` per request),
at each concurrency level (default 1, 4, 16, 64 concurrent connections), the
generator runs a 0.5 s warm-up and then `--duration` seconds (default 4) of
closed-loop load: each connection sends a request, reads the whole response
and sends the next. It reports requests per second, latency p50 / p95 / p99 /
max (send to last byte), errors with their HTTP statuses, the server's CPU use
(CPU seconds of the postmaster and all its children per wall-clock second,
from `/proc`, i.e. cores), the largest server process RSS, and the load
generator's own CPU use. Throughput counts the responses completed inside
the measurement window; requests still in flight at its end are abandoned,
and a 1 s pause (`--settle`) lets the server finish them before the next
point. With the defaults a run takes about 4 minutes.

Server settings: [`postgresql.bench.conf`](postgresql.bench.conf)
(`pg_restapi` + `pg_auth` preloaded, 256 MB `shared_buffers`, keep-alive at
its defaults: 15 s idle timeout, 1,000 requests per connection), port from
`--http-port`.

## How to reproduce

```sh
export BENCH_BIN=/path/to/alohadb/bin BENCH_DATA=/scratch/api BENCH_PORT=55962
./run.sh --http-port 55963                                  # all scenarios, ~4 min
./run.sh -- --scenarios rest_read,rpc --concurrency 1,8,32,128 --duration 10 --keepalive on
```

Arguments after `--` go to `loadgen.py` (`--scenarios`, `--concurrency`,
`--signin-concurrency` (default 1,4,16), `--duration`, `--warmup`,
`--settle`, `--keepalive both|on|off`). To compare worker counts, add
`pg_restapi.workers = N` to the cluster's `postgresql.conf` (restart), run
once per setting with different `--out` directories and put the runs side
by side with `compare.py "1 worker=a/apiload.json" "2 workers=b/apiload.json"`.
[`mpload.py`](mpload.py) is a multi-process client for the `rest_read`
request, to cross-check results that the single-process load generator
may limit (`mpload.py --port P --apikey <anon key>`).
Results: `results/apiload.json` (every point) and `results/summary.md`
([`summarize.py`](summarize.py)). The load generator and the server share
the machine unless you run `loadgen.py` elsewhere (`--url`, and drop
`--server-pid`): on a small machine the Python client's own CPU use caps
the measured throughput, which the `client CPU` column shows.

## Several workers (after 21.8)

`pg_restapi.workers` runs several HTTP worker processes (see the main
README). [`results/workers.md`](results/workers.md) compares one and two
workers on the same 2 vCPU machine (two alternating runs each, quiet
machine). Mean of the two runs, req/s:

| Scenario | keep-alive on, c = 16: 1 → 2 workers | keep-alive off, c = 16: 1 → 2 workers |
|---|---:|---:|
| `rest_read` | 3,151 → 4,549 (1.44x) | 2,925 → 2,592 (0.89x) |
| `rest_write` | 1,264 → 1,977 (1.56x) | 1,247 → 1,425 (1.14x) |
| `rpc` | 1,194 → 1,828 (1.53x) | 1,094 → 1,419 (1.30x) |
| `rest_rpc` | 3,227 → 4,354 (1.35x) | 2,956 → 2,561 (0.87x) |
| `auth_signin` | 16 → 30 (1.89x) | 16 → 30 (1.88x) |

Sign-ins now use both CPUs; with keep-alive, reads and writes gain
1.2–1.7x from 4 connections on. At one connection nothing changes. Small
reads without keep-alive measured 0.74–0.98x with `loadgen.py` (and 0.97x
at 4, 1.10–1.20x from 16 connections with the multi-process `mpload.py`):
see `results/workers.md` for why, and for the cause of the sign-in
"collapse" reported below (a WAL group-commit stall, now fixed, and CPU
starvation on the shared machine).

## Results of the included run (21.7)

Scale: default scenarios and levels, 4 s per point, 20 users, `items` with
100,000 rows; client and server on the project's shared 2 vCPU / 7.5 GiB
server (AlohaDB 21.7), both niced (`nice 10`), plain HTTP over loopback. Other
jobs on the machine kept the load average at about 3–7 during the run, so
the numbers are noisy and pessimistic: the server never had a full core to
itself (see the server CPU column). Full tables:
[`results/summary.md`](results/summary.md); raw: `results/apiload.json`.

Peak throughput and latency per scenario (best concurrency level):

| Scenario | keep-alive on: req/s (conc.) | p50 / p99 ms at c = 1 | keep-alive off: req/s (conc.) |
|---|---:|---:|---:|
| `rest_read` (point read) | 1,615 (16) | 0.65 / 8.0 | 2,110 (64) |
| `rest_list` (indexed top-20) | 1,579 (16) | 0.73 / 2.1 | 628 (64) |
| `rest_write` (insert, RLS) | 501 (16) | 2.7 / 8.0 | 450 (64) |
| `rpc` (`/rpc`, API key) | 426 (4) | 1.9 / 12.8 | 299 (16) |
| `rest_rpc` (`/rest/v1/rpc`, anon) | 1,772 (64) | 2.8 / 22.4 | 864 (4) |
| `auth_signin` (password) | 15 (1) | 66 / 78 | 16 (4) |

Observations:

- **One worker serves everything** (21.7; see *Several workers* above).
  `pg_restapi` handled all HTTP requests in a single background worker, so requests are processed one at a time:
  server CPU stayed below one core, throughput flattens from about 4–16
  concurrent connections on, and beyond that latency grows linearly with
  concurrency (p50 ≈ concurrency / throughput, e.g. 30–140 ms at 64
  connections). On a bigger machine the HTTP tier will not use more than one
  core.
- **Sign-in is bcrypt-bound** (cost 10, about 65 ms of CPU each): at most about
  15 sign-ins per second per server, whatever the concurrency, and while a
  sign-in runs every other request on the server waits behind it.
- **Sign-in without keep-alive collapses at 16 concurrent clients**: 4 req/s
  with p50 2.5 s while the server used only 0.3 cores (reproduced three
  times; with keep-alive the same load runs at 13 req/s, CPU-bound). Worth a
  look at how the worker accepts new connections while a slow request runs.
  (Investigated after 21.8: not reproducible on a quiet machine; a WAL
  group-commit stall, since fixed, and CPU starvation; see
  `results/workers.md`.)
- **Keep-alive** results were mixed: with it, `rest_list`, `rest_write` and
  `rpc` ran 1.6–5x faster at one connection, while `rest_read` was equal and
  `rest_rpc` faster without it. Over loopback without TLS a TCP handshake costs
  microseconds, so these swings are mostly noise from the loaded machine;
  rerun on a quiet host. Keep-alive does consistently save client CPU (about
  0.1 vs 0.3–0.5 cores at the same throughput), and its large gain is with
  TLS (2.8 → 0.6 ms per request in the `pg_restapi` docs).
- **Writes** (one transaction and WAL flush per request, `synchronous_commit
  = on`) top out around 400–500 req/s on this disk.
- The `/rpc` function-call API (API key) peaked at about a quarter of the
  throughput of the same function through `/rest/v1/rpc` (anon JWT): 426 vs
  1,772 req/s; at one connection the two were close. (Cause, fixed after
  21.8: every API-key request updated the key's `last_used_at`, a row lock
  and a WAL flush per request.)
- No request failed (errors 0 at every point). The largest server process RSS
  was 58 MB.

The sign-in points of the main run were disturbed (one request blocked for
4 s), so the sign-in scenario was run again on its own with the 1 s pause
between points that `loadgen.py` now makes by default
(`results/apiload_signin_rerun.json`; the table above uses that rerun). The
main run was made before that pause was added.
