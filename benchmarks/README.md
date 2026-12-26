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

## Frameworks: Express and Fastify (2026-10-09)

`benchmarks/frameworks.sh` (`npm run bench:frameworks`) runs Express 5 and
Fastify 5, unchanged, with one JSON route (`{ hello: 'world' }`) on
`node:http` and on the node:http compat server (`compat/register.js`
preload) over both transports. Same methodology as above: `wrk -t4 -c256
-d10s` after a 3s warm-up, client pinned away from the server.

```
benchmarks/frameworks.sh               # 3 rounds, server on CPU 0
benchmarks/frameworks.sh 2 0-3 4-7     # 2 rounds, server on 4 cores
```

### Single core (average of 3 rounds)

| Framework | node:http | compat, thread transport | compat, LocalEventLoop |
| --- | --- | --- | --- |
| Express | 19.5k | **29.8k (1.53x)** | 29.0k (1.49x) |
| Fastify | 32.1k | 45.1k (1.40x) | **50.6k (1.58x)** |

### Four cores, one process (average of 2 rounds)

| Framework | node:http | compat, thread transport | compat, LocalEventLoop |
| --- | --- | --- | --- |
| Express | 18.3k | **41.5k (2.3x)** | 28.0k (1.5x) |
| Fastify | 30.7k | **95.0k (3.1x)** | 46.4k (1.5x) |

p99 latency: 0.4-1s on node:http, 9-45ms on the compat server.

On one core the frameworks' own JavaScript is most of the cost, so the
transport saves less on Express than on Fastify. With more cores the thread
transport moves the networking off the JavaScript thread; the
LocalEventLoop runs everything on it, so it stays at its single-core numbers.

## HTTP/3 (2026-12-24)

Hello world over HTTP/3 next to HTTP/2 on the same napi-http server
(`http3: true`), and HTTP/2 on `node:http2` for reference. Node.js has no
HTTP/3 server to compare with.

```
SERVER_CPUS=0-3 CLIENT_CPUS=4-7 node benchmarks/http3.mjs
```

8 connections, 32 requests at a time on each, 5 seconds:

| Server and protocol | Requests/s | Mean latency |
| --- | --- | --- |
| napi-http, HTTP/3 | 45.7k | 5.6 ms |
| napi-http, HTTP/2 | 22.8k | 11.1 ms |
| node:http2, HTTP/2 | 37.0k | 6.9 ms |

Read these with care. The HTTP/3 client is the addon's own (`http3.js`,
Rust on tokio's threads) and the HTTP/2 client is `node:http2` on one
JavaScript thread, both in the benchmark's process: the HTTP/2 rows mostly
measure that client, and the HTTP/3 row is not comparable with them. What
the HTTP/3 row says is that the server sustains this rate over QUIC. The
HTTP/2 row of napi-http being under `node:http2`'s is not explained yet.

## What the node:http compat work cost (2026-12-24)

The work on `'upgrade'`, `'clientError'`, interim responses and HTTP/3
(branch `compat-fixes`) added code to the path of every connection. Hello
world, `wrk -t4`, three alternating 8-second runs against the commit before
(`3760365`), server and client pinned apart:

| Server | Before | After | Change |
| --- | --- | --- | --- |
| local transport, 64 connections, 1 core | 126.6k | 124.4k | -1.7% |
| compat on the local transport, 64 connections | 105.1k | 104.3k | -0.8% |
| thread transport, 256 connections, 2 cores | 173.5k | 160.8k | -7.3% |
| compat on the thread transport, 256 connections | 135.9k | 130.0k | -4.4% |

The thread transport's loss has no single cause that was found: the same
system calls, about 3% more instructions per request (33.6k to 34.7k,
callgrind), and 10% to 30% more first-level cache misses. The wrapper that
rewrites the status line of HTTP/1.0 answers accounts for about 1%.
