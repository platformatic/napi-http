# Benchmarks: the measurement log

This is the record of what was measured, in the order it was measured: each
section has its date, its method and its numbers, and the later ones
supersede the earlier ones (the newest are at the end). It is kept as it
was written, so that a number in the rest of the documentation can be
traced to the run it came from.

- To measure yourself: [How to benchmark](../docs/how-to/benchmark.md).
- To understand the results: [Where the speed comes from](../docs/explanation/performance.md).

## The first comparison (2026-08-16)

Hello-world comparison of napi-http against `node:http`, [Bun.serve](https://bun.sh),
and [uWebSockets.js](https://github.com/uNetworking/uWebSockets.js). Every server
returns `200` with `Content-Type: text/plain` and an 11-byte body.

### Methodology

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

### Results

#### Single core

| Server | Req/s | Avg latency |
| --- | --- | --- |
| uWebSockets.js | ~90k | 2.8ms |
| Bun.serve | ~70k | 3.7ms |
| **napi-http** | **~52k** | **4.9ms** |
| node:http | ~25k | 40ms (max 1.8s) |

#### Four cores, one process

| Server | Req/s |
| --- | --- |
| **napi-http** | **~106-122k** |
| uWebSockets.js | ~79-85k (flat — single event loop) |
| node:http | ~24k (flat — single event loop) |

### Reading the numbers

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

## Large response bodies (2026-12-26)

A Buffer of 16 KiB or more that is written to a response is no longer
copied into the batch that goes to Rust: the batch carries a marker, and
Rust sends the Buffer's own memory. Before, each chunk of a large body was
copied two or three times in user space on its way out (775 KB of `memcpy`
for a 320 KB response on the local transport, against 60 KB on `node:http`),
which made a static file slower than on plain Node.js.

One 320 KB body from an application on the compat layer, one core,
`wrk -t4 -c64`, requests per second. The machine was busy with other work
during these runs, so read them as ratios:

| Response | node:http | thread, before | thread, after | local, before | local, after |
| --- | --- | --- | --- | --- | --- |
| a file piped to the response | 2.2k | 2.3k | 2.7k | 1.55k | 2.6k |
| `res.end(buffer)` | 11.2k | 4.0k | 10.5k | 7.3k | 14.5k |

On the local transport the piped file went from 1.40M to 0.43M instructions
per request (callgrind; 0.71M on `node:http`). The same file as a static
asset of Next.js 16.5 (`next start`, one core) was at 0.65x of `node:http`
on the local transport and 0.95x on the thread transport; after, both are
level with it or a little above (1.0x to 1.15x from one run to the next).

The threshold was measured with `res.end(buffer)`, by reference against
copied: on the local transport equal at 16 KiB, +15% at 32 KiB, 2x at
64 KiB; on the thread transport +7% at 16 KiB, +33% at 32 KiB, +70% at
64 KiB. Hello world costs no more instructions than before on either
transport.

Strings are still copied, whatever their size.

## Back-pressure on responses (2026-12-27)

`res.write()` used to return true whatever the client did, and `'drain'` was
never emitted: a large file piped to a slow client was read whole into the
process. Now a response counts what it wrote and the transport has not
taken to send. The transport takes 1 MiB of a response as it comes; past
that, `write()` returns false, and `'drain'` follows when the client has
taken enough. Rust says so in answer to a mark that travels with the chunks
of the response, one for every 512 KiB.

A response of 48 MiB written to a client that reads nothing: the handler
stops after about 3 MiB (the buffers of the two sockets and the window), on
both transports and over HTTP/2, where it used to write all of it.

What it costs a client that keeps up, measured against the commit before
(`6e6a032`). The machine was busy, so the timings are medians of eight
alternating runs and the instruction counts (callgrind, 30,000 requests on
64 connections) are what to go by. On the thread transport they vary by a
few percent with how requests fall into batches: those are the means of
three runs.

| Case | Before | After |
| --- | --- | --- |
| hello world, thread transport, instructions per request | 31,927 | 31,678 |
| hello world, local transport, instructions per request | 11,950 | 12,077 |
| a response written in three pieces, thread, instructions per request | 43,010 | 42,028 |
| a response written in three pieces, local, instructions per request | 20,459 | 19,986 |
| a 320 KB file piped to the response, thread, requests/s | 2,487 | 2,435 |
| a 320 KB file piped to the response, local, requests/s | 2,325 | 2,330 |

Two things that were tried first and cost more. Asking Rust at every
`write()` over the high water mark, as the 16 KiB of `node:http` would have
it, made the piped file 20% slower on the thread transport: each of its
64 KiB chunks waited for an answer from another thread. Answering on the
next tick instead, as Node.js does when the kernel takes a write at once,
still paused and resumed the file stream for every chunk: 50% more
instructions per request. Hence the window: a client that keeps up never
makes `write()` return false (see A7 in `compat/README.md`).

Two changes came with it on the thread transport:

- The answer to a mark does not wait for the batch of request-body events
  it travels in to fill. With every `write()` waiting for its answer, the
  round trip took 1.26 ms with that wait and 0.08 ms without.
- Connections have `TCP_NODELAY`, like those of `node:http` and of the local
  transport. Without it the last bytes of a chunk over HTTP/2 waited for the
  client's delayed ACK: 4 MiB in 64 chunks took 2.6 s, and takes under
  0.1 s.
  Hello world is unchanged within the noise. Pipelined requests gain the
  most (`wrk -s benchmarks/pipeline.lua`, 16 deep, 64 connections, 2 cores):
  24.6k to 88k requests/s.

## Responses answered later (2026-12-27)

A handler that answers after the turn of the event loop its request arrived
in (after a timer, a `setImmediate`, I/O) is what most applications have.
On the thread transport such a response left in two writes, the head and
then the body, with `Transfer-Encoding: chunked`: the heads and the bodies
that JS had queued went to Rust in two calls, and the head was on its way
before the body arrived. On the local transport, and when the handler
answers at once, it leaves in one write with a `Content-Length`, as on
`node:http`.

Now they go in one call (`writeResponses`), and a response that is whole in
it is sent like one answered at once. A large batch of heads no longer
leaves ahead of its bodies either: past a size threshold the flush waits for
the code that is running to return, not for the threshold alone.

`HANDLER=late` answers hello world in a `setImmediate`. Against the commit
before (`54aae84`), 64 connections, both built with the same dependency
versions: instructions per request are means of three callgrind runs of
30,000 requests, requests/s are medians of eight alternating `wrk` runs.

| Case | Before | After |
| --- | --- | --- |
| thread transport, instructions per request | 38,265 | 33,615 |
| compat on thread, instructions per request | 54,603 | 49,678 |
| thread transport, 2 cores, requests/s | 67,307 | 72,073 |
| compat on thread, 2 cores, requests/s | 55,942 | 61,858 |
| thread transport, 1 core, requests/s | 45,864 | 50,110 |
| compat on thread, 1 core, requests/s | 38,791 | 42,753 |

Responses answered at once are unchanged: hello world 29,350 and 29,157
instructions per request, a response written in three pieces 39,797 and
39,390 (means of two runs, within the run-to-run variation of the thread
transport).

## TLS with aws-lc-rs in place of ring (2026-12-28)

rustls deprecates its ring provider (0.23.48) because ring has no
post-quantum key exchange. The provider is now aws-lc-rs, the default of
rustls, for HTTPS, HTTP/3 and the HTTP client. With every peer that knows
it, the key exchange is X25519MLKEM768, the hybrid of X25519 and ML-KEM-768
that browsers and Node.js (from OpenSSL 3.5) offer first.

Server CPU time for a full TLS 1.3 handshake with a 2048-bit RSA
certificate, on the local transport: 3,000 handshakes from a Node.js 24
client, medians of three runs.

| Client offers | ring | aws-lc-rs |
| --- | --- | --- |
| its defaults (Node.js 24) | 1.46 ms, over P-384 | 0.71 ms, over X25519MLKEM768 |
| X25519 only | 0.66 ms | 0.68 ms |
| P-256 only | 0.65 ms | 0.74 ms |

The first row is what changes for most clients. The ring provider of
rustls 0.23.49 prefers P-384, the slowest group it has, and a client that
did not send a share for it is asked to try again. With aws-lc-rs such a
client gets the post-quantum hybrid for half the CPU time.

Hello world over HTTPS with `wrk`, 64 connections, medians of six
alternating runs:

| Case | ring | aws-lc-rs |
| --- | --- | --- |
| kept connections, local transport, 1 core, requests/s | 61,081 | 61,376 |
| kept connections, thread transport, 2 cores, requests/s | 66,650 | 65,937 |
| a connection per request, local transport, 1 core, requests/s | 7,550 | 7,269 |
| a connection per request, thread transport, 2 cores, requests/s | 12,514 | 11,620 |

`wrk` resumes its sessions in the last two rows (at 0.65 ms a full
handshake, one core could do 1,500 a second): resuming is 4 to 7% slower.
Plain HTTP is untouched: 11,984 and 11,982 instructions per request.

The binary for Linux x64 grows from 5.2 MB to 7.3 MB, and building it needs
a C compiler.

## Request bodies on the thread transport (2026-12-28)

An upload was the one workload where the default server was slower than
`node:http`. Two things made it so, both on the way of a body from hyper to
the handler:

- every chunk was copied three times in user space (into the event that
  crosses to the JS thread, into the buffer JS reads the events into, and
  into a Buffer of its own), and a batch with more than 16 KiB of chunks
  took a fresh 256 KiB buffer: with 64 KiB uploads V8 ran a full
  collection about every 300 requests (every 625 now);
- hyper read 16 KiB at a time: its read buffer was capped at
  `maxHeaderSize`, hyper's only limit on a request head. A 64 KiB body took
  four reads and reached the handler in five chunks.

Now a chunk of 8 KiB or more reaches the handler as the memory hyper read
it into, wrapped in a Buffer of its own, as on the local transport: it is
not copied at all. And hyper reads up to 128 KiB at a time; the head is
held to `maxHeaderSize` when its request reaches the server's handler,
which answers a larger one with a 431 as before. A 64 KiB body arrives in
one chunk.

`HANDLER=echo` reads the body and answers with its size. `wrk -t4 -c64`
with a POST of that size, against the commit before (`0382f24`) and
`node:http`, requests per second, medians of five alternating runs:

| Body | Cores | node:http | Before | After |
| --- | --- | --- | --- | --- |
| 64 KiB | 1 | 12,096 | 6,734 | 20,323 |
| 64 KiB | 2 | 14,884 | 12,718 | 30,961 |
| 16 KiB | 1 | 21,992 | 17,952 | 37,143 |
| 16 KiB | 2 | 22,985 | 26,529 | 63,570 |
| 1 KiB | 1 | 25,793 | 50,762 | 51,146 |
| 1 KiB | 2 | 28,598 | 80,364 | 89,153 |

CPU time for a 64 KiB upload on one core went from 156 to 52 microseconds
(`node:http`: 85). The same handler as a `node:http` application on the
compat layer, which copied each chunk once more, medians of four runs:

| Body | Cores | node:http | Before | After |
| --- | --- | --- | --- | --- |
| 64 KiB | 1 | 13,096 | 5,596 | 18,796 |
| 64 KiB | 2 | 15,031 | 10,655 | 27,224 |
| 16 KiB | 1 | 22,348 | 16,187 | 32,954 |

Hello world is unchanged: 67,323 and 66,736 requests/s on one core, 102,482
and 102,090 on two; 29,062 and 29,358 instructions per request, within the
run-to-run variation of the thread transport (local transport: 11,982 and
11,997).

The limit on the head got exact on the way. hyper refuses a head that is
not complete in a full read buffer, so one of up to twice `maxHeaderSize`
could pass: with `maxHeaderSize: 65536` a header of 70,000 bytes was
served. It is refused now.

## Large responses on the thread transport (2026-12-28)

A run of every handler of `local-vs-batched.mjs` against `node:http` found
the thread transport at two times `node:http` or more everywhere except on
large response bodies: 1.2 times for a 16 KiB Buffer, 1.4 times for a
16 KiB string, and level with it for a 64 KiB string. Three things, each on the way of a
body from the handler to the other thread:

- **A wake for every Buffer that was sent.** A Buffer that goes to Rust by
  reference is released on the JS thread once it is sent. Rust asked the JS
  thread to do that as soon as there was one to release, which under load
  is a turn of the event loop per response: 1.1 `epoll_pwait` calls per
  request against 0.075 for a hello world, and the requests that wait were
  no longer handled together. Now the server takes them back when it lends
  the next ones, and Rust asks for a turn only after the server has not
  come by for 5 ms.
- **The size from which a Buffer goes by reference.** With the wake gone a
  reference is cheaper than the copy from 8 KiB on (a tenth less CPU at
  8 KiB and at 12 KiB, the same at 4 KiB). It was 16 KiB; the local
  transport stays there.
- **One batch for all the responses of a turn.** Strings and small Buffers
  are copied into the batch of body events, and a string is given three
  bytes of room per character. Thirteen strings of 16 KiB did not fit the
  256 KiB buffer the server keeps, so every batch got a buffer of its own.
  Now a batch that needs 64 KiB of room goes to Rust once the response
  being written is whole, as on the local transport.

`wrk -t4 -c64`, one response body of that size, requests per second,
medians of five to seven alternating runs against the commit before
(`c2b8a3b`) and `node:http`. The machine was busy with other work, so read
them as ratios:

| Body | Cores | node:http | Before | After |
| --- | --- | --- | --- | --- |
| Buffer, 8 KiB | 1 | 27,088 | 48,693 | 55,389 |
| Buffer, 16 KiB | 1 | 28,729 | 34,670 | 62,447 |
| Buffer, 16 KiB | 2 | 31,671 | 72,081 | 86,966 |
| Buffer, 64 KiB | 1 | 20,549 | 23,953 | 34,051 |
| Buffer, 64 KiB | 2 | 24,337 | 50,501 | 58,068 |
| Buffer, 256 KiB | 1 | 13,311 | 14,180 | 17,530 |
| string, 16 KiB | 1 | 21,392 | 32,235 | 41,308 |
| string, 16 KiB | 2 | 25,816 | 58,068 | 61,962 |
| string, 64 KiB | 1 | 13,457 | 14,437 | 15,408 |
| string, 64 KiB | 2 | 15,075 | 22,008 | 39,041 |

The same handlers as a `node:http` application on the compat layer, one
core: a 16 KiB Buffer 28,684 / 32,064 / 51,567, a 64 KiB Buffer 22,882 /
24,883 / 35,500, a 16 KiB string 22,110 / 33,055 / 35,045.

A 64 KiB string on one core gains less than its CPU time says (66 to 55
microseconds per request, 39 in the best runs): every response is a batch
of its own there, and on one core the two threads then take turns for
each.

Hello world is unchanged: 29,263 and 29,290 instructions per request, and
the same system calls per request (0.075 `epoll_pwait`, 0.12 `write`).

## Uploads against uWebSockets.js: what the handler does with the chunks (2026-12-28)

The local transport is level with uWebSockets.js on every handler measured
so far except one: `HANDLER=echo`, which counts the bytes of the request
body and drops them, takes 1.5 times the CPU for a 64 KiB upload. The two
servers read the body with the same system calls (one `recv` and one
`send` per request). The difference is what a chunk is:

- uWebSockets.js gives `onData` an ArrayBuffer over its receive buffer
  that is valid until the callback returns. A handler that keeps a chunk
  has to copy it.
- Here a chunk of `'data'` is a Buffer that stays valid, like on
  `node:http`: the memory it was read into, kept until the Buffer is
  collected. That costs what the echo handler never uses: Node.js takes
  about 7,000 instructions to wrap memory in a Buffer and 2,000 to release
  it, every 64 MB of them start a mark-compact collection, and the next
  body is read into memory that is not in the CPU's cache.

`HANDLER=collect` keeps the chunks, as a handler that parses the body
does (on uWebSockets.js with the copy that takes). `wrk -t4 -c64`, one
core, CPU microseconds per request, medians of five alternating runs:

| Body | Handler | local transport | uWebSockets.js |
| --- | --- | --- | --- |
| 64 KiB | echo (drops the chunks) | 35.7 | 22.7 |
| 64 KiB | collect (keeps them) | 32.0 | 31.7 |
| 16 KiB | echo | 16.8 | 14.1 |
| 16 KiB | collect | 16.8 | 16.7 |

Tried and not kept, on the local transport: copying chunks instead of
lending them (slower at 16 KiB and at 64 KiB), and handing them over in
one buffer that is reused (no page faults and no collections any more,
but two copies: slower at 64 KiB, level at 16 KiB). Releasing a chunk as
soon as its `'data'` listeners returned gains 9% at 64 KiB, and would need
chunks that are only valid inside the listener.

## A few connections on the thread transport (2026-12-28)

Every measurement above uses 64 connections or more. With fewer, the
thread transport was far below `node:http`: 720 requests per second on
one connection, where `node:http` does 24,000.

The cause was the way requests are gathered into one call to JavaScript.
After the first request of a batch, Rust waited for more with a timeout of
50 microseconds (`requestHeadersBatchMaxWaitUs`), until the batch held
8 KiB. A timer of tokio has a resolution of a millisecond, so that wait
took one to two milliseconds, and every batch under 8 KiB (about 64
requests without a body) paid it. At 64 connections the server was busy
for that long anyway; below, it sat idle.

The batch no longer waits on a timer. The connections that are ready get
one turn of the scheduler (`tokio::task::yield_now`), which also polls the
sockets, and the batch leaves when a turn added nothing to it. The option
now bounds how long a batch that keeps growing is gathered.

`wrk --latency`, a hello world, the server on one core:

| Connections | | node:http | Before | After |
| --- | --- | --- | --- | --- |
| 1 | requests/s | 24,474 | 724 | 17,673 |
| 1 | median | 36 us | 1.31 ms | 54 us |
| 8 | requests/s | 30,630 | 7,064 | 56,100 |
| 8 | median | 204 us | 1.34 ms | 135 us |
| 32 | requests/s | 30,603 | 45,296 | 74,389 |
| 32 | median | 0.94 ms | 529 us | 411 us |
| 64 | requests/s | 31,117 | 72,406 | 80,438 |
| 64 | median | 1.83 ms | 827 us | 754 us |

The compat layer on one connection: 679 to 14,405 requests per second; on
eight: 6,072 to 47,812. A 1 KiB upload on one connection: 668 to 12,257
(`node:http`: 20,382).

Throughput under load went up as well, since the batches are as large as
before and leave earlier (`wrk -t4 -c64`, requests per second, medians of
three alternating runs): 75,154 to 82,894 on one core and 101,467 to
113,993 on two; 67,596 to 74,220 with 256 connections; 62,373 to 66,140
with 1,024; pipelined requests 91,566 to 99,384; a 1 KiB upload 58,024 to
64,940.

One connection whose requests come one after the other stays below
`node:http` on this transport (0.7 times): each request crosses from the
tokio thread to the JavaScript thread and back, and there is nothing to
share that cost with. Leaving the scheduler turn out does not change it
(18,000 requests per second). The local transport has no such crossing
and does 29,900.

## A few connections on the local transport (2026-12-28)

With 64 connections the local transport is level with uWebSockets.js.
With one to eight it was not: half its throughput with two.

A turn of the event loop that brings one request costs what a batch
otherwise spreads over many. With callgrind, a hello world took 26,400
instructions per request on one connection and 12,500 on 64;
uWebSockets.js takes 13,900 and 11,300. Of the 14,000 per turn, these are
gone:

- **A Buffer and a DataView for every batch.** The heads of a batch were
  read through `subarray()` of the buffer Rust fills, with a new DataView,
  and the responses went back as `subarray()` of the two batch buffers.
  The parser now takes the buffer, a length and a view that is made once,
  and `localApply()` the buffers and how much of them was written.
- **A reference for every Buffer argument.** napi-rs holds a `Buffer`
  argument through a reference (created, kept in a global handle, released
  on drop). `localApply()` only reads during the call: it takes
  `BufferSlice`, which is the pointer and the length.

That is 22,500 instructions per request.

- **A turn of the libuv loop for every request.** After a tick that
  called a handler, the loop went back to libuv, which polls, finds
  tokio's descriptor readable and calls back, and tokio polls again: two
  `epoll` calls and Node.js's own work per iteration (2,500 instructions)
  for a request that was there already. A tick that brought eight requests
  or fewer is now followed by another one right away, up to the four ticks
  a libuv callback may take. With requests back to back this is 20,000
  instructions per request. After a larger batch nothing changes: the turn
  is a small part of the work then, and libuv's own handles wait no longer
  than before.

`wrk -t1`, a hello world, the server on one core, requests per second,
the best of five alternating runs (another job was running on the
machine; the medians say the same with more noise):

| Connections | Before | After | uWebSockets.js |
| --- | --- | --- | --- |
| 1 | 33,143 | 33,950 | 44,170 |
| 2 | 50,933 | 66,832 | 102,655 |
| 4 | 79,207 | 89,711 | 120,865 |
| 8 | 92,519 | 97,571 | 120,500 |
| 16 | 113,944 | 116,526 | 129,866 |

A handler that answers in a `setImmediate()`, four connections: 60,274
to 70,618 (medians). The compat layer, two connections: 40,317 to 45,961.
With 64 and 1,024 connections, pipelined requests and uploads nothing
moved (CPU per request within 3%, in both directions).

One connection does not gain: its next request is not there yet when the
server looks. And two to eight stay well behind uWebSockets.js. What is
left of a turn is not this library's to remove: the iteration of the libuv
loop with Node.js's callback scope around its immediates, the callback
scope every call into JavaScript needs for `process.nextTick()` and
promises to run when they should, and tokio's own tick behind libuv's
poll.

## What a lingering close costs (2026-12-28)

A socket that is closed with bytes nobody read is reset. On Windows the
client then loses what it had not read: the 413 of a body that was too
large, the RST_STREAM of an HTTP/2 stream refused after `session.close()`.
So the thread transport can keep a socket it shut down open until the
client is done, for a second at most, and read what still comes
(`src/linger.rs`).

Doing that for every connection costs a task, a timer and one more event
per connection. `wrk -t4 -c64` with `Connection: close`, a hello world, the
server on one core, medians of 8 alternating runs:

| | Requests/s | CPU per request |
| --- | --- | --- |
| Closed at once | 26,513 | 39.1 us |
| Every connection lingers | 23,824 | 42.3 us |
| Lingers where a client has a reason to send | 26,685 | 38.2 us |

The last row is what is done: a connection lingers when the socket holds
bytes at the time it is closed (one `recv()` that finds nothing otherwise),
when it speaks HTTP/2, or when it is one of TLS, where a client answers the
close with an alert and a handshake costs far more than this. A plain
HTTP/1 connection whose request was read whole is closed at once, like
before. Keep-alive connections are not concerned.

## Frameworks, again (2026-12-28)

The same `benchmarks/frameworks.sh` as on 2026-10-09 (one core, `wrk -t4
-c256`, average of 3 rounds), requests per second:

| Framework | node:http | compat, thread transport | compat, LocalEventLoop |
| --- | --- | --- | --- |
| Express | 18.4k | 36.1k (1.96x, was 1.53x) | **47.2k (2.56x, was 1.49x)** |
| Fastify | 31.9k | 53.3k (1.67x, was 1.40x) | **72.7k (2.28x, was 1.58x)** |

With fewer connections (`wrk -t1`, average of 2 rounds):

| | Connections | node:http | thread | LocalEventLoop |
| --- | --- | --- | --- | --- |
| Express | 1 | 18.9k | 11.7k (0.62x) | 18.2k (0.96x) |
| Express | 8 | 20.2k | 30.9k (1.53x) | 44.3k (2.19x) |
| Express | 64 | 20.0k | 43.2k (2.16x) | 54.0k (2.70x) |
| Fastify | 1 | 25.6k | 15.2k (0.59x) | 24.5k (0.96x) |
| Fastify | 8 | 35.8k | 48.1k (1.34x) | 75.6k (2.11x) |
| Fastify | 64 | 35.6k | 67.9k (1.90x) | 96.9k (2.72x) |

One connection whose requests come one after the other is where
`node:http` is not beaten: level on the LocalEventLoop, and 0.6x on the
thread transport, where every request crosses to the JavaScript thread and
back. Before the batch timer was removed (see above) the thread transport
answered about 700 requests per second there.

Next.js 16.5 (`next start`, one core, `wrk -t4 -c64`, average of 2 rounds):

| Route | node:http | thread | LocalEventLoop |
| --- | --- | --- | --- |
| `/` (prerendered page) | 2,570 | 4,949 (1.93x) | 5,703 (2.22x) |
| `/ssr` | 1,423 | 2,611 (1.83x) | 2,962 (2.08x) |
| `/api/legacy` | 1,709 | 3,606 (2.11x) | 3,729 (2.18x) |
| `/dynamic` | 456 | 633 (1.39x) | 670 (1.47x) |
| `/large.txt` (static file) | 1,485 | 1,756 (1.18x) | 1,774 (1.19x) |

## The local transport as the default (2026-12-29)

`createServer()` runs on the local transport on Linux and macOS since this
day (`transport.js`); the thread transport is the default on Windows only,
where the local one does not exist. What decided it: the thread transport
does not catch up with the local one when it gets a second core. Hello
world and 16 KiB responses, 64 connections, requests per second:

| | node:http | thread, 1 core | local, 1 core | thread, 2 cores | local, 2 cores |
| --- | --- | --- | --- | --- | --- |
| hello | 32.7k | 83.8k | 126.8k | 113.2k | 130.4k |
| hello, TLS | 21.5k | 64.8k | 103.2k | 94.0k | 102.9k |
| 16 KiB, TLS | 13.8k | 32.4k | 38.6k | 44.4k | 51.8k |

The thread transport spends about 1.5x the CPU of the local one per request
(12.5 against 8.4 µs for a hello world).

To be the default, the local transport got what only the thread transport
had: HTTP/2 on every server (not only `node:http2` ones), `maxBodyBytes`,
`maxHeaderSize`, `requestTimeoutMs` and `headersTimeoutMs`, the lingering
close, and HTTP/3. What that costs a keep-alive hello world, in user-space
instructions per request under callgrind (which does not depend on what
else the machine does; `wrk -c32`):

| | Rust | whole process |
| --- | --- | --- |
| before | 8,638 | 12,030 |
| as first written | 8,868 | 12,220 |
| now | 8,716 | 12,070 |

Three things were found on the way:

- A method of the local server around `_handleRequestStart` (for the 431 of
  a head over `maxHeaderSize`) cost every request 3 to 5% of its CPU time. The
  check is one comparison in the method itself now.
- With HTTP/3 the request path (`handle`, `Respond`) had two instances, one
  per type of request body. Every function they call then has two callers,
  and the compiler stopped inlining them: 190 instructions. Both protocols
  go through one body type now (`batch::RequestBody`).
- The lingering close wraps the connection, and the wrapper's reads and
  writes were calls of their own: 110 instructions, about 55 once inlined.

In CPU time the difference to before is inside what this machine measures
while other work runs on it: 8.44 against 8.50 µs per request (medians of 8
alternating rounds, best 8.33 against 8.31). A connection per request
(`Connection: close`) pays for the lingering close and for the look at what
the client starts with (HTTP/2's preface): between nothing and 4% in two
series of alternating rounds, too noisy to say more.

HTTP/3 (`benchmarks/http3.mjs`, the server on one core, 8 connections with
32 requests at a time; the client is the limit here, see the script):

| | thread | local |
| --- | --- | --- |
| HTTP/3 | 40.4k | 42.0k |
| HTTP/2 | 25.1k | 36.3k |

## Requests answered before their body (2026-12-29)

A handler that answers before the request body is in used to leave the
rest of the body in memory for good (the plain server), or the request
object (the compat layer): 400 KiB per such upload in the first case. The
fix is outside of the path of a request that is answered after its body,
or that has none. A hello world on the local transport, in user-space
instructions per request (callgrind, `wrk -c32`): 12,078 after, 12,066
before, which is inside what two runs of one binary differ by.

## One request per turn, and a profile-guided build (2026-12-30)

With 64 connections the local transport is level with uWebSockets.js.
With one to four it was a quarter to 40% behind, and this is where the
difference was.

### What a turn costs

A turn of the event loop that brings one request pays for everything a
batch spreads over many. Three of those costs are gone:

- **A callback scope for every batch.** Calling the handlers went through
  Node.js's callback scope, which exists so that `process.nextTick()` and
  promises run when the call returns: 1,700 instructions and two
  allocations, for handlers that queue neither. The batch is now a plain
  call, `_onBatch()` says in what it returns whether anything was left
  open (a response not ended, a handler that returned a promise), and only
  then is a scope opened and closed for the queues to run. The compat
  layer keeps a scope for every batch.
- **A second call to hand the responses back.** The responses written
  while the handlers ran went to Rust through `localApply()`: 1,900
  instructions for a call that copies a few hundred bytes. Rust now knows
  the batch buffer, and `_onBatch()` returns how much of it was written.
- **Looking again when nobody is there.** After a small batch the loop
  looks once more before it goes back to libuv, which pays with two
  connections and up, and never with one: its next request is not there
  yet. Two looks in a row that found nothing now stop the looking, and
  one in sixteen checks whether that is still so.

### Where the rest was

Instructions do not explain what was left. With callgrind's cache
simulation (`--cache-sim=yes`, a second-level cache of 256 KiB), per
request:

| | Instructions | L1 instruction misses | L2 instruction misses |
| --- | --- | --- | --- |
| One connection, before | 20,143 | 1,678 | 143 |
| One connection, with the changes above | 18,037 | 1,560 | 116 |
| One connection, profile-guided build | 14,826 | 1,156 | 25 |
| One connection, uWebSockets.js | 13,864 | 352 | 0.5 |
| 64 connections, before | 11,921 | 322 | 22 |
| 64 connections, profile-guided build | 9,170 | 32 | 15 |
| 64 connections, uWebSockets.js | 11,252 | 135 | 0.5 |

A request on a connection of its own walks through about 100 KiB of code,
70 KiB of it the addon's: tokio's tick, hyper's parser and encoder, the
batch, each a piece of a function that holds much more than the path
taken. Every turn loads it again, where a batch of 32 loads it once.

### A profile-guided build

`npm run build:pgo` builds the addon instrumented, serves the load of
`benchmarks/pgo-train.mjs` with it (both transports, the compat layer, one
connection and hundreds, bodies in both directions, pipelining, TLS,
HTTP/2, HTTP/3, the client: 25 seconds), and builds again with what it
counted. The compiler then puts what a request runs through together and
the rest out of the way, and inlines by how often a call is made.

`wrk -t1`, a hello world, the server on one core, requests per second,
medians of five alternating runs:

| Connections | Before | With the changes | Profile-guided | uWebSockets.js |
| --- | --- | --- | --- | --- |
| 1 | 33,067 | 35,344 | 39,901 | 44,581 |
| 2 | 65,788 | 74,289 | 98,074 | 107,396 |
| 4 | 87,799 | 100,317 | 121,139 | 120,251 |
| 64 | 103,965 | 102,889 | 116,718 | 108,220 |
| 256 | 91,422 | 91,019 | 116,944 | 105,173 |

CPU per request with one connection: 24.8, 22.4 and 18.6 µs, against 15.2
for uWebSockets.js. What is left there is the iteration of the libuv loop
and tokio's tick behind it, once per request.

The same build on what else was measured, 64 connections, the plain build
of the same sources first:

| Workload | Plain | Profile-guided |
| --- | --- | --- |
| Thread transport, hello world | 71,906 | 83,870 |
| Thread transport, hello world, 2 connections | 22,308 | 26,957 |
| Compat layer, local | 83,053 | 100,139 |
| Compat layer, thread | 60,875 | 78,490 |
| TLS, local | 85,566 | 93,920 |
| A 16 KiB response, local | 66,223 | 74,845 |
| A streamed response, local | 96,272 | 113,783 |

The test suite passes on the profile-guided build as on the plain one.

One thing the profile did to the thread transport had to be undone. A
worker of tokio's multi-thread runtime polls a task through a pointer;
the profile says which tasks those are, the compiler calls them by name
and then inlines them, and the worker's loop became one function of
890 KB with hyper, h2 and rustls in it. The register coalescer took five
and a half of the nine minutes that build needed. The tasks of the server
are now spawned through a call that is never inlined (`src/outlined.rs`):
that build takes 80 seconds, where the plain one takes 50, and the thread
transport is as fast as it was with the large function. All of
`npm run build:pgo` is three minutes.

The profile belongs to the sources and to the way they are built: cargo
puts the profile settings (and `--target`) into the names of the symbols,
and a build whose names differ uses nothing of it, without a word. The
script runs both builds with the same options for that reason.

### The queue of the listening socket

Found on the way: 256 connections opened at once took a second to be
served. Rust's listening sockets have a queue of 128 (libuv's, and so
node:http's, 511), a server that is busy for a moment does not accept, and
the system drops what the queue cannot hold: each of those clients tries
again after a second. The local transport accepts on the thread that runs
the handlers, so it showed first. Both transports now ask for 511.

256 connections at once, until each had an answer: 1,161 ms before, 32 ms
now (node:http 75 ms).

## The numbers at the top of the README (2026-12-30)

The profile-guided build (`npm run build:pgo`) of the commit after the
section above, Node.js 24.18, uWebSockets.js 20.72, an i7-7700 that other
jobs were using too.

A hello world, the server on one core, `wrk -t4`, nine alternating runs of
two seconds after a second of warm-up, requests per second:

| | 64 connections, median | best | 256 connections, median | best |
| --- | --- | --- | --- | --- |
| napi-http, local transport | 116,861 | 140,159 | 104,364 | 130,626 |
| uWebSockets.js | 106,710 | 126,641 | 102,638 | 117,962 |
| node:http | 28,318 | 31,983 | 27,718 | 30,288 |

CPU per request at 64 connections (medians): 9.0 µs, 9.8 µs and 35.7 µs.

`benchmarks/frameworks.sh` (one core, `wrk -t4 -c256`, average of 3
rounds), requests per second:

| Framework | node:http | compat, thread transport | compat, local transport |
| --- | --- | --- | --- |
| Express 5.3 | 19,137 | 38,031 (1.99x) | 44,654 (2.33x) |
| Fastify 5.12 | 29,442 | 61,075 (2.07x) | 79,775 (2.71x) |

The Next.js figures are those of 2026-12-28 above, from the plain build.

## A request that comes alone (2026-12-30)

With one or two connections, 99.9% of the turns of the local transport
bring one request (three connections: one or two, four: two or three, eight
and more: four and more). Such a request was parsed, put in a batch of one,
handed to JavaScript by another task, and its response written when its
connection was polled again. Now, while requests come one per turn, the
handler runs where the request was read (`src/local_loop/solo.rs` decides):
what it answered before it returned is written by the same poll.

When to do it came from counting, the timings on this machine being too
noisy to choose with. Instructions and instruction-cache misses per
request (callgrind, plain build), the requests of a turn in one batch or
each alone:

| Requests in a turn | one batch | each alone |
| --- | --- | --- |
| 1 | 16,892 / 1,447 | 15,151 / 1,348 |
| 2 | 14,371 / 891 | 14,105 / 1,243 |
| 3 | 13,726 / 695 | 13,752 / 1,206 |
| 64 | 11,878 / 299 | 13,098 / 1,147 |

So only a request that is the first of its turn goes alone, after eight
turns in a row that brought a single one, and a turn that brings more
ends it. The requests of an HTTP/1 pipeline count once (the next is read
when the previous was answered: they all go alone), and a request with a
body waits for the batch (its head and what came with it reach the handler
in one call).

Per request, a client that waits 4 ms before its next request (a server
that goes idle in between: what one connection really is), then 16
pipelined requests on one connection, profile-guided builds:

| | before | now | uWebSockets.js |
| --- | --- | --- | --- |
| one connection: instructions | 16,714 | 15,601 | 14,355 |
| one connection: instruction-cache misses | 1,298 | 1,238 | 378 |
| pipelined: instructions | 10,776 | 9,702 | 7,833 |
| pipelined: instruction-cache misses | 839 | 737 | 73 |

Requests per second (`wrk -t1`, one core, medians of 9 and 5 runs):

| | before | now | uWebSockets.js |
| --- | --- | --- | --- |
| 1 connection | 39,305 | 40,066 | 43,402 |
| 2 connections | 98,036 | 98,364 | 106,328 |
| 4 connections | 120,347 | 120,497 | 120,041 |
| 64 connections | 129,785 | 129,062 | 129,155 |
| 1 connection, 16 pipelined | 338,080 | 346,840 | 407,552 |
| 2 connections, 16 pipelined | 511,328 | 513,896 | 754,112 |

A few percent where it applies, nothing lost where it does not. Not kept:
waiting 20 or 50 µs after a turn for the next request, to save a turn of
libuv's loop (the same throughput with one and two connections, 9% less
with three).

What is left with few connections and with pipelines is the Rust side of
a connection, and it has no hot spot. A pipelined request, plain build
with line tables, the 6,797 instructions of the addon by where their source
is: `core` 1,688 (inlined into the rest), hyper 1,490, this crate 1,161
(no line above 40), `http` 770 (the header maps), `bytes` 495, `alloc`
395, httparse 379. uWebSockets.js spends 3,116 in its own code for the
same request, and what both spend in V8 and Node.js is the same (3,738
here, 3,889 there).

## A profile-guided build that did not use its profile (2026-12-30)

The compiler looks functions up in the profile by name, and the names
carry a hash of how their crate was built. A second build that differs
from the instrumented one (another `--target`, other profile settings)
finds nothing, uses nothing, and says nothing: a plain build, 10 to 30%
slower, that nothing tells from the other. `npm run build:pgo` now asks
the compiler to name the functions it found nothing for
(`-Cllvm-args=-pgo-warn-missing-function`), counts them
(`scripts/pgo-check.mjs`), and fails above 2% of the profile's functions,
or when no crate read the profile at all. So does CI, which builds with it.

Functions compiled without counts, of the 12,720 of the profile:

| The second build | |
| --- | --- |
| as the first | 0 |
| for another target (none given, against the host's given) | 3,276 |
| with other profile settings (`codegen-units = 2`) | 5,261 |

Functions whose branches changed since the profile was made (other
sources) are counted with them; the compiler names those without being
asked.

What the profile-guided build gives the frameworks, measured the same day
(compat layer, server on one core, plain build against profile-guided
build, 4 alternating rounds, median and best, requests per second; the
machine was busy and the runs of the local transport spread by 10%):

| | plain | profile-guided | |
| --- | --- | --- | --- |
| Fastify, thread transport, 256 connections | 55,276 / 56,376 | 61,926 / 63,595 | +12% / +13% |
| Fastify, local transport, 256 connections | 70,737 / 78,915 | 73,704 / 87,573 | +4% / +11% |
| Express, local transport, 256 connections | 40,229 / 48,601 | 47,428 / 49,581 | +18% / +2% |
| Next.js `/`, local transport, 64 connections | 5,561 / 5,695 | 5,691 / 5,722 | +2% / +0.5% |
| Next.js `/ssr` | 3,068 / 3,082 | 2,909 / 3,095 | −5% / +0.4% |
| Next.js `/api/legacy` | 3,655 / 3,668 | 3,734 / 3,807 | +2% / +4% |

About a tenth for Fastify, less than the noise for Next.js, whose time is
its own JavaScript.

## An async scope for each request (2027-01-01)

The handlers of a batch ran in one async scope, so what one did to the
async context was there for the next (`AsyncLocalStorage.enterWith()`),
and on the compat layer the write callbacks and the `'finish'` and
`'close'` listeners of a batch ran from one tick, in the context of one
of its requests. Now each head and each body event is dispatched inside
an `AsyncResource` made in `listen()` (`lib/async-scope.js`), and the
compat layer queues a tick for each write callback and each `'close'`.

What it costs, a hello world with 64 connections on the local transport,
instructions per request (callgrind, Node.js 24.24.0, profile-guided
build):

| | Before | After | |
| --- | --- | --- | --- |
| Plain server | 9,194 | 9,457 | +2.9% |
| Compat layer | 20,826 | 22,309 | +7.1% |

In time it is at the edge of what this machine can tell (`wrk -t4 -c64`,
one core, medians of alternating runs of three seconds, requests per
second; other jobs were running):

| | Node.js | Before | After | |
| --- | --- | --- | --- | --- |
| Compat layer, hello world, 7 runs | 24.24.0 | 97,248 | 92,074 | −5% |
| Compat layer, hello world, 9 runs | 24.24.0 | 91,996 | 94,227 | +2% |
| Compat layer, hello world, 9 runs | 26.15.1 | 92,425 | 89,257 | −3% |
| Compat layer, thread transport, 5 runs | 24.24.0 | 73,897 | 71,948 | −3% |
| Fastify, 7 runs | 24.24.0 | 81,067 | 86,841 | +7% |
| Express, 7 runs | 24.24.0 | 47,673 | 48,541 | +2% |
| Plain server, 7 runs | 24.24.0 | 114,545 | 115,008 | 0% |
| Plain server, thread transport, 5 runs | 24.24.0 | 88,889 | 94,377 | +6% |
| Compat layer, 1 connection, `wrk -t1`, 5 runs | 24.24.0 | 31,045 | 31,948 | +3% |
| Plain server, 1 connection, `wrk -t1`, 5 runs | 24.24.0 | 38,832 | 39,450 | +2% |

In the two runs of nine, the plain server was at 124,289 (24.24.0) and
117,061 (26.15.1): the compat layer, with the scopes, serves a quarter
less than the plain server.

## Node.js 24 and Node.js 26 (2027-01-01)

Everything above was measured on Node.js 24.18. This is one run of the
numbers the README and the launch post quote, on Node.js 24.24.0 and on
Node.js 26.15.1 (the latest of each line that day), at commit `29f9ebd`
with the profile-guided build, uWebSockets.js 20.72, Express 5.3, Fastify
5.12, Next.js 16.5, on the same i7-7700, which other jobs were using too.
Each step ran on one version and then on the other; inside a step the
servers alternate. The rows of the compat layer are from before the async
scopes of the section above. The server is on one core and `wrk` on the others,
unless a row says two cores. Runs last three seconds after a second of
warm-up.

### node:http by version

`node:http` itself, a hello world, 64 connections, `wrk -t4`, seven
alternating runs, medians (measured after the rest, on a busier machine):

| Node.js | Requests/s | CPU per request | of which user |
| --- | --- | --- | --- |
| 24.18.0 | 28,820 | 35.1 µs | 23.5 µs |
| 24.24.0 | 38,102 | 27.2 µs | 16.1 µs |
| 26.15.1 | 42,377 | 24.4 µs | 14.3 µs |

A third more on 24.24 than on 24.18, and a tenth more again on 26.15. The
multiples over `node:http` of the sections above are those of 24.18: a
hello world was 4.1 times `node:http` there (129.4k against 31.4k, nine
runs on 24.18.0 that morning), and is 3.2 times on 24.24 and 2.8 times on
26.15.

### A hello world

`wrk -t4`, medians of nine alternating runs, requests per second and CPU
per request:

| | 24.24.0, 64 connections | 26.15.1, 64 connections | 24.24.0, 256 connections | 26.15.1, 256 connections |
| --- | --- | --- | --- | --- |
| napi-http, local transport | 136,984 (7.54 µs) | 134,912 (7.66 µs) | 128,851 (7.80 µs) | 132,230 (7.60 µs) |
| uWebSockets.js | 120,853 (8.52 µs) | 124,480 (8.30 µs) | 101,918 (9.87 µs) | 124,284 (8.11 µs) |
| hyper alone (a Rust program, plain build) | 132,080 (7.74 µs) | 126,797 (8.15 µs) | 129,684 (7.75 µs) | 128,262 (7.85 µs) |
| compat layer, local transport | 102,011 (10.13 µs) | 112,931 (9.15 µs) | 106,600 (9.43 µs) | 107,075 (9.39 µs) |
| napi-http, thread transport | 91,009 (11.36 µs) | 97,426 (10.48 µs) | 87,360 (11.53 µs) | 84,941 (11.81 µs) |
| compat layer, thread transport | 79,992 (12.92 µs) | 80,582 (12.72 µs) | | |
| node:http | 43,024 (24.07 µs) | 47,617 (21.73 µs) | 38,279 (26.38 µs) | 46,332 (21.79 µs) |

hyper alone has no Node.js in it: its two columns of a connection count
are the same binary, and their difference is the noise of the machine.
The profile-guided build of napi-http is level with that plain build
(plain against plain, hyper alone was 5 to 9% ahead on 2026-12-18).

`wrk -t1`, by number of connections, medians of nine (of five for the
pipelined ones):

| | napi-http, 24.24.0 | uWebSockets.js | node:http | hyper alone | napi-http, 26.15.1 | uWebSockets.js | node:http | hyper alone |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 connection | 40,097 | 43,924 | 31,289 | 45,147 | 40,647 | 44,678 | 32,676 | 45,488 |
| 2 connections | 98,173 | 104,123 | 41,380 | 104,863 | 103,537 | 107,807 | 47,225 | 105,615 |
| 4 connections | 119,239 | 118,969 | 44,908 | 126,155 | 118,496 | 120,312 | 52,992 | 124,590 |
| 64 connections | 128,141 | 128,462 | 45,004 | 129,771 | 127,335 | 125,539 | 50,910 | 127,412 |
| 256 connections | 120,708 | 122,178 | 43,256 | 123,829 | 121,700 | 123,730 | 48,673 | 124,201 |
| 1 connection, 16 pipelined | 324,992 | 386,917 | | | 294,634 | 369,861 | | |
| 2 connections, 16 pipelined | 456,421 | 702,688 | | | 527,989 | 819,701 | | |

Against uWebSockets.js: 0.91x at one connection, 0.94x to 0.96x at two,
level within 2% from four up, 0.80x to 0.84x and 0.64x to 0.65x pipelined;
6 to 26% ahead with the four client threads of the first table.

### The transports, TLS, two cores

64 connections, `wrk -t4`, medians of five (the hello world on one core is
the row of nine above), requests per second:

| | Node.js | node:http | thread, 1 core | local, 1 core | thread, 2 cores | local, 2 cores |
| --- | --- | --- | --- | --- | --- | --- |
| Hello world | 24.24.0 | 43,024 | 91,009 | 136,984 | 127,691 | 142,592 |
| Hello world | 26.15.1 | 47,617 | 97,426 | 134,912 | 131,656 | 144,736 |
| Hello world over TLS | 24.24.0 | 26,426 | 71,020 | 94,808 | 113,564 | 121,753 |
| Hello world over TLS | 26.15.1 | 26,305 | 70,832 | 94,788 | 116,896 | 122,185 |
| A 16 KiB response, TLS | 24.24.0 | 18,721 | 39,505 | 47,167 | 50,004 | 56,267 |
| A 16 KiB response, TLS | 26.15.1 | 19,218 | 42,090 | 43,016 | 50,004 | 55,851 |

With the same cores the local transport is ahead in every row. Over TLS
the thread transport with two cores is now ahead of the local one with
one, which it was not on 2026-12-29.

### Uploads

64 connections, `wrk -t4`, medians of five, requests per second and CPU
per request. `echo` counts the bytes of the body and drops them, `collect`
keeps the chunks until the end:

| | napi-http, 24.24.0 | uWebSockets.js | node:http | napi-http, 26.15.1 | uWebSockets.js | node:http |
| --- | --- | --- | --- | --- | --- | --- |
| 64 KiB, echo | 31,243 (33.1 µs) | 46,678 (22.2 µs) | 16,619 (60.5 µs) | 32,125 (32.2 µs) | 53,391 (19.4 µs) | 16,588 (62.4 µs) |
| 64 KiB, collect | 33,190 (30.3 µs) | 32,434 (31.9 µs) | 12,214 (84.8 µs) | 29,277 (35.1 µs) | 34,837 (28.9 µs) | 13,791 (75.1 µs) |
| 16 KiB, echo | 77,982 (13.3 µs) | 83,049 (12.4 µs) | 29,284 (35.4 µs) | 68,634 (15.1 µs) | 77,046 (13.4 µs) | 28,082 (36.9 µs) |
| 16 KiB, collect | 71,540 (14.0 µs) | 68,104 (15.2 µs) | 30,183 (34.3 µs) | 74,782 (13.8 µs) | 63,258 (16.3 µs) | 30,117 (33.7 µs) |

### Frameworks

`benchmarks/frameworks.sh` (`wrk -t4 -c256`, average of 3 rounds):

| Framework | Node.js | node:http | compat, thread transport | compat, local transport |
| --- | --- | --- | --- | --- |
| Express 5.3 | 24.24.0 | 21,232 | 36,656 (1.73x) | 47,184 (2.22x) |
| Express 5.3 | 26.15.1 | 20,634 | 40,528 (1.96x) | 48,665 (2.36x) |
| Fastify 5.12 | 24.24.0 | 35,889 | 62,456 (1.74x) | 83,206 (2.32x) |
| Fastify 5.12 | 26.15.1 | 38,975 | 62,540 (1.60x) | 79,935 (2.05x) |

By number of connections (`wrk -t1`, average of 2 rounds):

| | Node.js | node:http | thread | local | |
| --- | --- | --- | --- | --- | --- |
| Express, 1 connection | 24.24.0 | 19,261 | 13,122 | 19,948 | 1.04x |
| Express, 8 connections | 24.24.0 | 21,361 | 32,265 | 46,043 | 2.16x |
| Express, 64 connections | 24.24.0 | 21,627 | 46,067 | 54,134 | 2.50x |
| Express, 1 connection | 26.15.1 | 19,337 | 14,055 | 20,541 | 1.06x |
| Express, 8 connections | 26.15.1 | 24,454 | 33,305 | 47,263 | 1.93x |
| Express, 64 connections | 26.15.1 | 24,398 | 47,313 | 55,999 | 2.30x |
| Fastify, 1 connection | 24.24.0 | 26,999 | 17,161 | 27,108 | 1.00x |
| Fastify, 8 connections | 24.24.0 | 40,526 | 50,839 | 85,515 | 2.11x |
| Fastify, 64 connections | 24.24.0 | 40,311 | 76,650 | 104,944 | 2.60x |
| Fastify, 1 connection | 26.15.1 | 27,446 | 17,342 | 27,985 | 1.02x |
| Fastify, 8 connections | 26.15.1 | 39,373 | 49,154 | 88,813 | 2.26x |
| Fastify, 64 connections | 26.15.1 | 39,566 | 70,226 | 109,350 | 2.76x |

Next.js with `next start` (`wrk -t4 -c64`, average of 3 rounds):

| Route | Node.js | node:http | compat, thread transport | compat, local transport |
| --- | --- | --- | --- | --- |
| `/` | 24.24.0 | 2,649 | 4,477 (1.69x) | 5,254 (1.98x) |
| `/` | 26.15.1 | 2,843 | 5,285 (1.86x) | 6,009 (2.11x) |
| `/ssr` | 24.24.0 | 1,388 | 2,561 (1.85x) | 2,630 (1.89x) |
| `/ssr` | 26.15.1 | 1,476 | 2,627 (1.78x) | 2,713 (1.84x) |
| `/api/legacy` | 24.24.0 | 1,929 | 3,774 (1.96x) | 3,850 (2.00x) |
| `/api/legacy` | 26.15.1 | 1,785 | 3,786 (2.12x) | 3,957 (2.22x) |
| `/dynamic` | 24.24.0 | 451 | 625 (1.39x) | 690 (1.53x) |
| `/dynamic` | 26.15.1 | 458 | 641 (1.40x) | 683 (1.49x) |
| `/large.txt` | 24.24.0 | 1,533 | 1,658 (1.08x) | 1,778 (1.16x) |
| `/large.txt` | 26.15.1 | 1,583 | 1,850 (1.17x) | 1,817 (1.15x) |

### HTTP/3

`benchmarks/http3.mjs`, 8 connections with 32 requests at a time on each,
the server on one core, requests per second:

| | Node.js | thread transport | local transport |
| --- | --- | --- | --- |
| napi-http, HTTP/3 | 24.24.0 | 37,828 | 37,861 |
| napi-http, HTTP/3 | 26.15.1 | 39,241 | 39,338 |
| napi-http, HTTP/2 | 24.24.0 | 25,621 | 34,752 |
| napi-http, HTTP/2 | 26.15.1 | 28,458 | 38,282 |
| node:http2, HTTP/2 | 24.24.0 | 29,448 | 31,730 |
| node:http2, HTTP/2 | 26.15.1 | 30,823 | 28,892 |

(The two columns of `node:http2` are the same server measured twice.)

### What the order of the handlers is worth

The handlers of a batch run one after the other, and the ticks and the
promises they queued run after them: the steps of the requests of a batch
interleave, where `node:http` handles a request to its end (its ticks
included) before it reads the next socket. To see what that alone is
worth, a preload gave the same order to `node:http`: it wraps the
`'request'` listener so that the requests read in one turn of the event
loop are handled from one `setImmediate()`. And the reverse on napi-http:
each request handled from a `setImmediate()` of its own (which also costs
it the answer in the batch: each response then goes back with a call of
its own).

64 connections, `wrk -t4`, medians of five alternating runs (Next.js: one
run of six seconds), requests per second:

| | Node.js | node:http | node:http, together | compat, local | compat, local, one by one |
| --- | --- | --- | --- | --- | --- |
| Hello world | 24.24.0 | 43,737 | 70,730 | 93,943 | |
| Hello world | 26.15.1 | 50,227 | 79,670 | 111,655 | |
| Fastify | 24.24.0 | 35,080 | 54,135 | 83,281 | 35,648 |
| Fastify | 26.15.1 | 37,004 | 68,642 | 84,617 | 39,768 |
| Express | 24.24.0 | 21,201 | 26,173 | 45,587 | 20,092 |
| Express | 26.15.1 | 20,823 | 26,694 | 45,700 | 21,762 |
| Next.js `/` | 24.24.0 | 2,618 | 5,601 | 6,064 | 2,530 |
| Next.js `/` | 26.15.1 | 2,780 | 5,928 | 6,413 | 2,691 |
| Next.js `/api/legacy` | 24.24.0 | 1,887 | 3,819 | 3,688 | 1,733 |
| Next.js `/api/legacy` | 26.15.1 | 1,837 | 3,616 | 3,829 | 1,770 |

(The plain server in the run of the first four rows: 117,055 and 129,940.)

With few connections (`wrk -t1`, medians of five), the same preload on
`node:http`: it costs with one connection, where there is nothing to put
together and the `setImmediate()` is overhead.

| | Node.js | 1 connection | together | 8 connections | together |
| --- | --- | --- | --- | --- | --- |
| Hello world | 24.24.0 | 30,881 | 27,133 (−12%) | 44,206 | 64,333 (+46%) |
| Hello world | 26.15.1 | 32,253 | 29,898 (−7%) | 53,100 | 74,004 (+39%) |
| Fastify | 24.24.0 | 26,620 | 24,534 (−8%) | 40,476 | 60,941 (+51%) |
| Fastify | 26.15.1 | 28,702 | 27,449 (−4%) | 44,543 | 67,903 (+52%) |

For Next.js the order is nearly all of the gain, for Fastify 40% to two
thirds of it, for Express a fifth to a quarter. The work is the same.
callgrind with a cache simulation of this CPU (32 KiB L1, 256 KiB L2),
the Next.js API route on Node.js 24.18, per request, in thousands:

| | Instructions | L1 instruction misses | L2 instruction misses | L2 data misses |
| --- | --- | --- | --- | --- |
| node:http | 2,306 | 51.3 | 28.7 | 22.0 |
| node:http, together | 2,345 | 46.1 | 12.4 | 16.2 |
| compat, local | 2,701 | 45.5 | 12.3 | 18.4 |
| compat, local, one by one | 2,611 | 55.9 | 31.2 | 25.3 |

(The instruction count of one configuration varies by 20% between runs.)
The calls per request are the same in both orders (`Module._load` 19,
`JSON.stringify` 1, `structuredClone` 1, `process.nextTick` 9 for the API
route). On the prerendered page there is a second effect: Next.js shares
work between requests for the same page that are in flight together
(`createHash` 2.00 calls per request one by one, 0.04 together).

With a second-level cache of 2 MiB simulated, the L2 instruction misses
are 1.1 together and 5.1 one by one (data: 7.7 and 9.1). So the gain of a
framework is expected to be smaller on a CPU with a large L2. That could
not be measured here: the figures of the frameworks are those of this
CPU.

## Node.js 26: a callback scope for every batch (2027-01-01)

On the local transport a batch that was answered whole is called without
Node.js's callback scope, and what its handlers queued for later
(`process.nextTick()`, `queueMicrotask()`, the rest of an `async`
function) was left to the next scope to close. Up to Node.js 24 that is
Node.js's own, in the check phase of the same turn of the event loop:
`Environment::CheckImmediate()` calls `RunAndClearNativeImmediates()`,
which opens a scope whatever there is to run. Node.js 26 returns from
both when there is no immediate (`src/env.cc` of v26.15.1 against
v24.24.0). So on Node.js 26 nothing ran the two queues before the next
event of the process.

One request on a connection that then stays open and silent, from a
client in another process; when the handler's tick, microtask and the
code after two `await` ran, after `res.end()`:

| | Node.js 22.22.3 | Node.js 24.24.0 | Node.js 26.15.1 |
| --- | --- | --- | --- |
| Plain server, local transport | 0.5 ms | 0.5 ms | not within 2 s |
| Compat layer, local transport | 1.5 ms | 1.4 ms | 1.4 ms |
| node:http | 2.4 ms | 2.5 ms | 1.9 ms |

The compat layer has a scope for every batch already, and the thread
transport is called through one. `npm test` had one failure on Node.js
26.15.1, the test of the order (an immediate ran before a tick queued
before it); CI ran Node.js 22 and 24 only.

What a scope for every batch costs, a hello world on the plain server,
instructions per request (callgrind, profile-guided build):

| | Node.js | Without | With | |
| --- | --- | --- | --- | --- |
| 1 connection | 24.24.0 | 14,789 | 16,937 | +14.5% |
| 1 connection | 26.15.1 | 13,347 | 15,040 | +12.7% |
| 64 connections | 24.24.0 | 9,417 | 9,412 | |
| 64 connections | 26.15.1 | 11,213 | 11,161 | |

On Node.js 24.24.0, 850 of them are `napi_open_callback_scope()` and 850
`napi_close_callback_scope()`, and `InternalCallbackScope::Close()` runs
1.95 times for a request: once for ours, and once for the scope Node.js
24 has in every turn.

And in time on Node.js 24.24.0, where it is not needed (`wrk -t1`, seven
alternating runs of two seconds, medians, requests per second):

| | Without | With | |
| --- | --- | --- | --- |
| 1 connection | 39,669 | 38,435 | −3.1% |
| 2 connections | 100,955 | 94,226 | −6.7% |
| 8 connections | 129,462 | 129,842 | |

So the scope is for where it is needed: every batch asks for it
(`SCOPE_EVERY_BATCH` in `lib/local-batched.js`) unless Node.js is 22 or
24, which `__test__/local-turn.spec.ts` holds to what they do, and CI
runs Node.js 26 too. Before and after, with uWebSockets.js 20.72 in the
same runs (`wrk -t1`, nine alternating runs of two seconds, medians,
requests per second, and CPU time per request):

| | Node.js | Before | After | | uWebSockets.js |
| --- | --- | --- | --- | --- | --- |
| 1 connection | 26.15.1 | 40,689 (16.9 µs) | 39,643 (17.9 µs) | −2.6% | 45,060 (14.2 µs) |
| 2 connections | 26.15.1 | 103,967 (10.1 µs) | 98,513 (10.6 µs) | −5.2% | 112,000 (9.3 µs) |
| 4 connections | 26.15.1 | 120,710 (8.7 µs) | 117,659 (8.9 µs) | −2.5% | 122,542 (8.5 µs) |
| 1 connection | 24.24.0 | 39,893 (18.4 µs) | 39,891 (18.3 µs) | | 44,178 (15.3 µs) |
| 2 connections | 24.24.0 | 101,170 (10.4 µs) | 101,873 (10.3 µs) | | 105,114 (10.0 µs) |
| 4 connections | 24.24.0 | 118,263 (8.9 µs) | 118,564 (8.8 µs) | | 119,350 (8.8 µs) |

On Node.js 26 the plain server is now 12% behind uWebSockets.js with one
connection and with two, and 4% with four; on Node.js 24 it is 10%, 3%
and 1% behind. Not done: the scope could be the one of the call itself
(`napi_make_callback()` in place of `napi_call_function()` and a scope
after it). By the profile that would be about 1,000 instructions instead
of 1,700; it was not measured. The responses a batch hands back with its
result would then be applied after the ticks ran, which may have written
more, so the hand-back has to change with it.
