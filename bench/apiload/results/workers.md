# One vs two HTTP workers (`pg_restapi.workers`)

Same benchmark as [`summary.md`](summary.md) (all six scenarios, 4 s per
point after 0.5 s warm-up, 20 users, `items` with 100,000 rows), run with
the build that adds `pg_restapi.workers`, once with `pg_restapi.workers = 1`
and once with `2` (what the automatic setting picks on this machine), twice
each, alternating (1, 2, 1, 2), on the project's shared 2 vCPU / 7.5 GiB
server with client and server niced (`nice 10`) and a load average of about
1–2 from the benchmark itself. Raw points: `apiload_workers1_a.json`,
`apiload_workers2_a.json`, `apiload_workers1_b.json`,
`apiload_workers2_b.json`; per-run tables below were made with
[`../compare.py`](../compare.py).

The one-worker numbers are higher than in [`summary.md`](summary.md) (21.7):
that run had the machine shared with other jobs (load 3–7), this one had it
to itself; and the same build also stops `/rpc` requests with an API key
from writing to the key's row on every request.

## Mean of the two runs

| Scenario | keep-alive | conc. | 1 worker req/s | 2 workers req/s | ratio | 1 worker p50 ms | 2 workers p50 ms | server CPU 1 → 2 (cores) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `rest_read` | on | 1 | 1,751 | 1,795 | 1.02x | 0.5 | 0.5 | 0.74 → 0.73 |
| `rest_read` | on | 4 | 2,796 | 3,594 | 1.29x | 1.2 | 1.0 | 0.93 → 1.46 |
| `rest_read` | on | 16 | 3,151 | 4,549 | 1.44x | 4.5 | 3.1 | 0.93 → 1.58 |
| `rest_read` | on | 64 | 3,204 | 4,495 | 1.40x | 18.4 | 12.1 | 0.92 → 1.57 |
| `rest_read` | off | 1 | 1,112 | 1,072 | 0.96x | 0.8 | 0.9 | 0.58 → 0.60 |
| `rest_read` | off | 4 | 2,694 | 2,002 | 0.74x | 1.3 | 1.8 | 0.92 → 0.94 |
| `rest_read` | off | 16 | 2,925 | 2,592 | 0.89x | 5.0 | 6.0 | 0.92 → 1.05 |
| `rest_read` | off | 64 | 2,953 | 2,903 | 0.98x | 20.4 | 21.2 | 0.92 → 1.10 |
| `rest_list` | on | 1 | 1,536 | 1,592 | 1.04x | 0.6 | 0.6 | 0.76 → 0.76 |
| `rest_list` | on | 4 | 2,609 | 3,174 | 1.22x | 1.2 | 1.1 | 0.94 → 1.39 |
| `rest_list` | on | 16 | 2,741 | 3,876 | 1.41x | 5.3 | 4.0 | 0.95 → 1.48 |
| `rest_list` | on | 64 | 2,852 | 4,250 | 1.49x | 21.7 | 13.0 | 0.95 → 1.61 |
| `rest_list` | off | 1 | 1,064 | 1,019 | 0.96x | 0.9 | 0.9 | 0.60 → 0.62 |
| `rest_list` | off | 4 | 2,358 | 1,917 | 0.81x | 1.5 | 1.9 | 0.93 → 0.99 |
| `rest_list` | off | 16 | 2,626 | 2,291 | 0.87x | 5.7 | 6.7 | 0.93 → 1.12 |
| `rest_list` | off | 64 | 2,534 | 2,625 | 1.04x | 24.2 | 23.2 | 0.94 → 1.18 |
| `rest_write` | on | 1 | 969 | 956 | 0.99x | 0.9 | 0.9 | 0.60 → 0.59 |
| `rest_write` | on | 4 | 1,244 | 1,853 | 1.49x | 2.5 | 1.7 | 0.70 → 1.12 |
| `rest_write` | on | 16 | 1,264 | 1,977 | 1.56x | 11.5 | 7.3 | 0.71 → 1.17 |
| `rest_write` | on | 64 | 1,288 | 2,036 | 1.58x | 47.9 | 30.6 | 0.70 → 1.19 |
| `rest_write` | off | 1 | 755 | 728 | 0.96x | 1.2 | 1.3 | 0.51 → 0.54 |
| `rest_write` | off | 4 | 1,213 | 1,242 | 1.02x | 3.0 | 2.9 | 0.70 → 0.80 |
| `rest_write` | off | 16 | 1,247 | 1,425 | 1.14x | 12.3 | 11.1 | 0.73 → 0.88 |
| `rest_write` | off | 64 | 1,238 | 1,367 | 1.10x | 48.7 | 46.2 | 0.69 → 0.84 |
| `rpc` | on | 1 | 814 | 829 | 1.02x | 1.1 | 1.1 | 0.83 → 0.83 |
| `rpc` | on | 4 | 1,140 | 1,662 | 1.46x | 2.7 | 2.2 | 0.97 → 1.57 |
| `rpc` | on | 16 | 1,194 | 1,828 | 1.53x | 12.4 | 8.3 | 0.97 → 1.71 |
| `rpc` | on | 64 | 1,123 | 1,890 | 1.68x | 55.9 | 32.6 | 0.97 → 1.71 |
| `rpc` | off | 1 | 641 | 612 | 0.95x | 1.4 | 1.5 | 0.72 → 0.73 |
| `rpc` | off | 4 | 1,092 | 1,108 | 1.01x | 3.4 | 3.3 | 0.95 → 1.25 |
| `rpc` | off | 16 | 1,094 | 1,419 | 1.30x | 14.1 | 10.5 | 0.95 → 1.42 |
| `rpc` | off | 64 | 1,111 | 1,491 | 1.34x | 57.4 | 42.8 | 0.96 → 1.46 |
| `rest_rpc` | on | 1 | 1,743 | 1,738 | 1.00x | 0.5 | 0.5 | 0.73 → 0.73 |
| `rest_rpc` | on | 4 | 2,932 | 3,515 | 1.20x | 1.1 | 0.9 | 0.94 → 1.37 |
| `rest_rpc` | on | 16 | 3,227 | 4,354 | 1.35x | 4.4 | 3.3 | 0.94 → 1.58 |
| `rest_rpc` | on | 64 | 3,387 | 4,693 | 1.39x | 17.8 | 11.6 | 0.94 → 1.58 |
| `rest_rpc` | off | 1 | 1,078 | 1,013 | 0.94x | 0.8 | 0.9 | 0.58 → 0.61 |
| `rest_rpc` | off | 4 | 2,372 | 1,989 | 0.84x | 1.4 | 1.9 | 0.86 → 0.93 |
| `rest_rpc` | off | 16 | 2,956 | 2,561 | 0.87x | 5.0 | 6.1 | 0.93 → 1.03 |
| `rest_rpc` | off | 64 | 3,049 | 2,817 | 0.92x | 20.6 | 22.1 | 0.94 → 1.09 |
| `auth_signin` | on | 1 | 16 | 16 | 1.01x | 63.2 | 62.6 | 0.98 → 0.98 |
| `auth_signin` | on | 4 | 16 | 31 | 1.99x | 193.3 | 126.8 | 0.98 → 1.94 |
| `auth_signin` | on | 16 | 16 | 30 | 1.89x | 936.5 | 536.9 | 0.99 → 1.90 |
| `auth_signin` | off | 1 | 16 | 16 | 0.99x | 63.4 | 64.1 | 0.97 → 0.96 |
| `auth_signin` | off | 4 | 16 | 26 | 1.66x | 250.3 | 148.8 | 0.98 → 1.65 |
| `auth_signin` | off | 16 | 16 | 30 | 1.88x | 998.0 | 539.0 | 0.98 → 1.90 |

## Cross-check with a multi-process client

`loadgen.py` is one Python process with one event loop; with the server
using both vCPUs it competes with it for CPU, and its own latency becomes
part of every measurement. [`../mpload.py`](../mpload.py) runs every
connection in its own process with blocking sockets (`rest_read` only, 5 s
per point), against the same clusters right after the runs above:

| keep-alive | conc. | 1 worker req/s (runs) | 2 workers req/s (runs) | ratio of means |
|---|---:|---:|---:|---:|
| on | 4 | 3,029 (3,151, 2,907) | 4,010 (4,029, 3,992) | 1.32x |
| on | 16 | 3,430 (3,523, 3,338) | 4,774 (4,877, 4,670) | 1.39x |
| on | 64 | 3,517 (3,551, 3,483) | 4,958 (4,818, 5,098) | 1.41x |
| off | 4 | 2,931 (2,956, 2,906) | 2,832 (2,861, 2,803) | 0.97x |
| off | 16 | 3,132 (3,323, 2,942) | 3,444 (3,351, 3,536) | 1.10x |
| off | 64 | 3,190 (3,282, 3,097) | 3,842 (3,624, 4,060) | 1.20x |

## Observations

- **Sign-in throughput doubles** (16 → 30–31 per second) and its latency
  under load halves: each worker hashes passwords on its own CPU. Server
  CPU goes from one core to two. This needed two other fixes in the same
  build: `pg_auth` 1.3 counts rate-limit hits per server process (one
  counter row per client address was locked by each sign-in until it
  committed, so sign-ins from one address ran one at a time), and the
  WAL group-commit fix below.
- **With keep-alive, REST and RPC requests gain 1.2–1.7x** from 4
  concurrent connections on (`rest_read` 3,151 → 4,549 req/s at 16
  connections, `/rpc` 1,194 → 1,828), with lower latency. The limit on this
  machine is its two vCPUs, shared by the two workers, the load generator
  (0.2–0.3 cores) and the kernel.
- **At one connection nothing changes** (within ±5%): one request at a
  time is served by one worker either way.
- **Without keep-alive, small reads got slower with `loadgen.py`**
  (`rest_read` 0.74x at 4 connections, 0.89x at 16, about equal at 64),
  while the multi-process client measured 0.97x at 4 and 1.10–1.20x from 16
  connections. Per request the server then spends about a third more CPU
  with two workers: a new connection costs each worker an event-loop round
  to accept it and one to serve it, and with the load spread over two
  half-busy workers those rounds no longer batch several connections, on a
  machine where three busy processes share two vCPUs. Writes, `/rpc` and
  sign-ins, which cost more per request, still gain without keep-alive
  (1.1–1.9x). Clients that reconnect for every small request on a 2-vCPU
  host may prefer `pg_restapi.workers = 1`; with keep-alive (the default of
  every HTTP client library) two workers win.
- No request failed (0 errors at every point).

## The "sign-in without keep-alive collapses" result of 21.7

[`summary.md`](summary.md) reported 4 sign-ins per second with p50 2.5 s at
16 connections without keep-alive while the server used 0.3 cores. On an
otherwise idle machine the 21.7 code does not show it: 16.0 sign-ins per
second at 16 connections without keep-alive, CPU-bound at 0.97 cores (as
with keep-alive). Two things explain the old number:

1. **A WAL group-commit stall (fixed).** AlohaDB's WAL group commit let a
   committing backend queue behind a flush in progress; when the leader had
   already collected the queue it woke the backend with its commit record
   still unflushed, and the backend then waited until some other process
   happened to flush WAL. With two workers this showed as whole 4 s points
   with no sign-in completed and the server idle (`WalGroupCommit` waits,
   and the other worker waiting on the first one's row lock); with one
   worker it needs another process flushing WAL at the same time
   (autovacuum, the background writer, other jobs on the host), which a
   busy shared machine provides. Waiters now flush themselves once the
   queue they joined has been served; in repeated runs the stalls are gone.
2. **CPU starvation.** The niced server got 0.3 cores from a machine with a
   load average of 3–7: at 65 ms of CPU per bcrypt hash that is 4–5
   sign-ins per second, and with 4 s points and multi-second latencies a
   closed-loop client completes only one or two requests per connection
   per point.

The accept path was checked too: the listen backlog (128) is far above 16
connections and no listen-queue overflow or SYN retransmission was counted
(`nstat`) during the runs. The event loop now also sends each response as
soon as it is ready (before, a response waited for the other requests of
the same round, up to a second with 16 sign-ins) and looks for new
connections after every busy round.

## Per run

### Run a

Duration per point: 4.0 s after 0.5 s warm-up · client and server on the same 2 vCPU machine · latency = send to last byte

**rest_read**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 1,669 | 0.56 | 0.74 | 1,816 | 0.52 | 0.74 | 1.09x |
| on | 4 | 2,510 | 1.44 | 0.9 | 3,727 | 1.0 | 1.53 | 1.49x |
| on | 16 | 3,238 | 4.27 | 0.92 | 4,596 | 3.1 | 1.58 | 1.42x |
| on | 64 | 3,144 | 18.65 | 0.93 | 4,753 | 11.32 | 1.59 | 1.51x |
| off | 1 | 1,134 | 0.82 | 0.59 | 1,115 | 0.84 | 0.61 | 0.98x |
| off | 4 | 2,638 | 1.33 | 0.91 | 2,013 | 1.83 | 0.93 | 0.76x |
| off | 16 | 2,905 | 5.06 | 0.92 | 2,642 | 5.76 | 1.05 | 0.91x |
| off | 64 | 2,876 | 20.48 | 0.92 | 2,921 | 20.97 | 1.12 | 1.02x |

**rest_list**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 1,490 | 0.62 | 0.76 | 1,659 | 0.56 | 0.76 | 1.11x |
| on | 4 | 2,533 | 1.24 | 0.95 | 3,014 | 1.1 | 1.27 | 1.19x |
| on | 16 | 2,640 | 5.46 | 0.96 | 3,752 | 4.57 | 1.42 | 1.42x |
| on | 64 | 2,742 | 22.77 | 0.96 | 4,170 | 13.3 | 1.6 | 1.52x |
| off | 1 | 1,027 | 0.91 | 0.61 | 1,005 | 0.94 | 0.63 | 0.98x |
| off | 4 | 2,239 | 1.59 | 0.93 | 1,872 | 1.98 | 0.99 | 0.84x |
| off | 16 | 2,538 | 5.89 | 0.93 | 2,356 | 6.52 | 1.13 | 0.93x |
| off | 64 | 2,527 | 24.37 | 0.94 | 2,515 | 24.25 | 1.17 | 1.00x |

**rest_write**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 957 | 0.94 | 0.6 | 934 | 0.93 | 0.58 | 0.98x |
| on | 4 | 1,246 | 2.52 | 0.72 | 1,777 | 1.89 | 1.1 | 1.43x |
| on | 16 | 1,271 | 11.47 | 0.72 | 1,890 | 7.49 | 1.16 | 1.49x |
| on | 64 | 1,252 | 48.91 | 0.68 | 2,057 | 30.22 | 1.2 | 1.64x |
| off | 1 | 791 | 1.15 | 0.52 | 702 | 1.3 | 0.53 | 0.89x |
| off | 4 | 1,198 | 3.08 | 0.71 | 1,290 | 2.83 | 0.84 | 1.08x |
| off | 16 | 1,242 | 12.53 | 0.74 | 1,395 | 11.23 | 0.88 | 1.12x |
| off | 64 | 1,196 | 48.79 | 0.67 | 1,413 | 46.34 | 0.85 | 1.18x |

**rpc**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 825 | 1.13 | 0.83 | 825 | 1.11 | 0.84 | 1.00x |
| on | 4 | 1,149 | 2.65 | 0.97 | 1,718 | 2.02 | 1.68 | 1.50x |
| on | 16 | 1,212 | 12.23 | 0.97 | 1,827 | 8.01 | 1.72 | 1.51x |
| on | 64 | 1,101 | 57.15 | 0.97 | 1,863 | 33.43 | 1.71 | 1.69x |
| off | 1 | 649 | 1.42 | 0.72 | 595 | 1.58 | 0.73 | 0.92x |
| off | 4 | 1,093 | 3.45 | 0.96 | 1,057 | 3.48 | 1.27 | 0.97x |
| off | 16 | 1,056 | 14.53 | 0.96 | 1,404 | 10.77 | 1.42 | 1.33x |
| off | 64 | 1,060 | 59.92 | 0.97 | 1,470 | 44.15 | 1.47 | 1.39x |

**rest_rpc**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 1,656 | 0.55 | 0.73 | 1,682 | 0.54 | 0.74 | 1.02x |
| on | 4 | 2,804 | 1.15 | 0.92 | 3,350 | 1.0 | 1.22 | 1.20x |
| on | 16 | 3,113 | 4.5 | 0.95 | 4,426 | 3.24 | 1.59 | 1.42x |
| on | 64 | 3,536 | 17.61 | 0.96 | 4,541 | 11.44 | 1.58 | 1.28x |
| off | 1 | 1,069 | 0.86 | 0.58 | 1,013 | 0.93 | 0.61 | 0.95x |
| off | 4 | 2,580 | 1.39 | 0.91 | 2,013 | 1.83 | 0.93 | 0.78x |
| off | 16 | 2,909 | 5.09 | 0.93 | 2,531 | 6.15 | 1.04 | 0.87x |
| off | 64 | 3,170 | 19.79 | 0.94 | 2,790 | 21.93 | 1.07 | 0.88x |

**auth_signin**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 16 | 63.48 | 0.98 | 16 | 62.64 | 0.98 | 1.01x |
| on | 4 | 16 | 191.5 | 0.99 | 31 | 127.26 | 1.94 | 1.97x |
| on | 16 | 16 | 937.27 | 0.99 | 30 | 507.81 | 1.86 | 1.86x |
| off | 1 | 16 | 63.91 | 0.97 | 16 | 64.53 | 0.97 | 1.00x |
| off | 4 | 16 | 252.19 | 0.98 | 26 | 143.77 | 1.63 | 1.62x |
| off | 16 | 16 | 996.61 | 0.99 | 31 | 519.41 | 1.92 | 1.93x |


### Run b

Duration per point: 4.0 s after 0.5 s warm-up · client and server on the same 2 vCPU machine · latency = send to last byte

**rest_read**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 1,834 | 0.51 | 0.74 | 1,773 | 0.54 | 0.73 | 0.97x |
| on | 4 | 3,083 | 1.01 | 0.95 | 3,461 | 0.96 | 1.38 | 1.12x |
| on | 16 | 3,065 | 4.69 | 0.94 | 4,502 | 3.18 | 1.57 | 1.47x |
| on | 64 | 3,263 | 18.06 | 0.91 | 4,236 | 12.86 | 1.55 | 1.30x |
| off | 1 | 1,090 | 0.86 | 0.57 | 1,030 | 0.91 | 0.6 | 0.95x |
| off | 4 | 2,750 | 1.34 | 0.93 | 1,990 | 1.85 | 0.94 | 0.72x |
| off | 16 | 2,946 | 4.99 | 0.92 | 2,540 | 6.15 | 1.05 | 0.86x |
| off | 64 | 3,030 | 20.25 | 0.92 | 2,885 | 21.53 | 1.08 | 0.95x |

**rest_list**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 1,583 | 0.57 | 0.75 | 1,525 | 0.61 | 0.76 | 0.96x |
| on | 4 | 2,685 | 1.13 | 0.94 | 3,334 | 1.04 | 1.5 | 1.24x |
| on | 16 | 2,842 | 5.06 | 0.95 | 4,002 | 3.5 | 1.53 | 1.41x |
| on | 64 | 2,963 | 20.71 | 0.95 | 4,330 | 12.63 | 1.62 | 1.46x |
| off | 1 | 1,101 | 0.84 | 0.6 | 1,032 | 0.92 | 0.62 | 0.94x |
| off | 4 | 2,478 | 1.48 | 0.92 | 1,962 | 1.89 | 0.99 | 0.79x |
| off | 16 | 2,715 | 5.6 | 0.93 | 2,227 | 6.91 | 1.11 | 0.82x |
| off | 64 | 2,540 | 24.04 | 0.94 | 2,735 | 22.09 | 1.19 | 1.08x |

**rest_write**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 980 | 0.91 | 0.6 | 979 | 0.93 | 0.6 | 1.00x |
| on | 4 | 1,242 | 2.54 | 0.69 | 1,930 | 1.58 | 1.14 | 1.55x |
| on | 16 | 1,257 | 11.52 | 0.7 | 2,065 | 7.02 | 1.17 | 1.64x |
| on | 64 | 1,324 | 46.86 | 0.71 | 2,016 | 31.05 | 1.18 | 1.52x |
| off | 1 | 718 | 1.21 | 0.5 | 754 | 1.23 | 0.54 | 1.05x |
| off | 4 | 1,228 | 2.92 | 0.7 | 1,193 | 2.9 | 0.77 | 0.97x |
| off | 16 | 1,252 | 12.03 | 0.72 | 1,455 | 10.93 | 0.88 | 1.16x |
| off | 64 | 1,279 | 48.64 | 0.71 | 1,322 | 46.11 | 0.83 | 1.03x |

**rpc**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 803 | 1.14 | 0.84 | 834 | 1.12 | 0.83 | 1.04x |
| on | 4 | 1,131 | 2.67 | 0.97 | 1,606 | 2.33 | 1.47 | 1.42x |
| on | 16 | 1,176 | 12.55 | 0.97 | 1,830 | 8.5 | 1.7 | 1.56x |
| on | 64 | 1,146 | 54.63 | 0.97 | 1,917 | 31.83 | 1.71 | 1.67x |
| off | 1 | 633 | 1.45 | 0.72 | 629 | 1.48 | 0.73 | 0.99x |
| off | 4 | 1,092 | 3.41 | 0.95 | 1,158 | 3.18 | 1.24 | 1.06x |
| off | 16 | 1,132 | 13.77 | 0.95 | 1,434 | 10.19 | 1.42 | 1.27x |
| off | 64 | 1,162 | 54.83 | 0.96 | 1,511 | 41.37 | 1.46 | 1.30x |

**rest_rpc**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 1,830 | 0.5 | 0.74 | 1,795 | 0.52 | 0.73 | 0.98x |
| on | 4 | 3,060 | 1.04 | 0.95 | 3,680 | 0.9 | 1.52 | 1.20x |
| on | 16 | 3,340 | 4.28 | 0.94 | 4,283 | 3.34 | 1.56 | 1.28x |
| on | 64 | 3,237 | 17.96 | 0.92 | 4,845 | 11.84 | 1.58 | 1.50x |
| off | 1 | 1,087 | 0.84 | 0.58 | 1,012 | 0.92 | 0.61 | 0.93x |
| off | 4 | 2,164 | 1.47 | 0.81 | 1,966 | 1.87 | 0.93 | 0.91x |
| off | 16 | 3,004 | 4.97 | 0.93 | 2,591 | 6.01 | 1.02 | 0.86x |
| off | 64 | 2,928 | 21.51 | 0.93 | 2,843 | 22.22 | 1.11 | 0.97x |

**auth_signin**

| keep-alive | conc. | 1 worker req/s | 1 worker p50 ms | 1 worker CPU | 2 workers req/s | 2 workers p50 ms | 2 workers CPU | 2 workers / 1 worker |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| on | 1 | 16 | 62.89 | 0.98 | 16 | 62.61 | 0.99 | 1.00x |
| on | 4 | 16 | 195.09 | 0.98 | 31 | 126.32 | 1.94 | 2.00x |
| on | 16 | 16 | 935.82 | 0.99 | 31 | 565.94 | 1.94 | 1.93x |
| off | 1 | 16 | 62.97 | 0.97 | 16 | 63.75 | 0.95 | 0.98x |
| off | 4 | 16 | 248.47 | 0.99 | 27 | 153.89 | 1.66 | 1.69x |
| off | 16 | 16 | 999.44 | 0.98 | 29 | 558.54 | 1.89 | 1.82x |

