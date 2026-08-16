# Benchmarks

Hello-world comparison of napi-http against `node:http`, [Bun.serve](https://bun.sh),
and [uWebSockets.js](https://github.com/uNetworking/uWebSockets.js). Every server
returns `200` with `Content-Type: text/plain` and an 11-byte body.

## Methodology

- **Load generator:** `wrk -t4 -c256 -d10s`, no pipelining. Do **not** use a
  single autocannon process: it saturates one core at ~50-55k req/s and
  silently caps every measurement of a faster server (use
  `multi-client.js` if autocannon is unavoidable).
- **Client/server isolation:** the client is pinned away from the server's
  cores with `taskset`. On hyperthreaded machines keep the server core's HT
  sibling idle.
- **Single-core runs:** server inside `docker run --cpuset-cpus=0
  --network=host`. Inside the cpuset, tokio sizes its worker pool to the
  visible cores automatically.
- **Multi-core runs:** server pinned to 4 cores on the host, two wrk client
  processes (2 threads × 170 connections each) on the remaining cores, results
  summed.
- Machine for the reference numbers below: Intel i7-7700 (4 cores / 8 threads),
  Linux 6.8, Node 24, Bun (oven/bun docker image), uWebSockets.js v20.52.0.

## Results (2026-08-16)

### Single core

| Server | Req/s | Avg latency |
| --- | --- | --- |
| uWebSockets.js | ~90k | 2.8ms |
| Bun.serve | ~70k | 3.7ms |
| **napi-http** | **~52k** | **4.9ms** |
| node:http | ~25k | 40ms (max 1.8s) |

### Four cores, one process

| Server | Req/s |
| --- | --- |
| **napi-http** | **~106-122k** |
| uWebSockets.js | ~79-85k (flat — single event loop) |
| node:http | ~24k (flat — single event loop) |

## Reading the numbers

- On a single core the ranking tracks how much userspace work each server does
  per request: uws is a C++ event loop with one thin JS callback; Bun is close
  behind; napi-http pays for its batching round trips; node:http pays for its
  full JS HTTP stack. `perf` shows napi-http's single core is ~61% kernel
  network stack — userspace is already the minority share.
- With more cores, napi-http is the only in-Node option whose **single
  process** scales: HTTP parsing and I/O run on the tokio pool while JS stays
  on its own thread. uws and node:http are one event loop each and need
  `cluster` (N processes, no shared state) to use additional cores.
- napi-http's throughput advantage grows with concurrency because larger
  batches amortize the JS boundary crossings, and it degrades gracefully under
  overload where node:http starts shedding errors and its p99 collapses into
  seconds.
