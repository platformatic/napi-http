# Where the speed comes from

napi-http serves a hello world at about three times the rate of
`node:http` on one core, and frameworks at about twice. This page explains where that
comes from, where it stops, and how to read the numbers. The numbers
themselves, with dates and methods, are in
[the measurement log](../../benchmarks/README.md).

## Where the time of `node:http` goes

For a small request, `node:http` spends most of its user time in
JavaScript and in the C++ around it: the parser calling back into
JavaScript for the head, the stream machinery of the request and the
response, the headers built as strings, the socket write going through
several layers. The kernel's share (reading, writing, waking up) is the
same for every server.

napi-http does the protocol work in compiled Rust and hands JavaScript only
what a handler needs, in batches (see
[How napi-http works](./architecture.md)). What is left in JavaScript is
close to the handler itself.

## Why it depends on the number of connections

With many connections, each turn of the event loop brings many requests,
and they share one crossing into JavaScript and back. The cost per request
of everything that happens once per turn (the event loop's own
bookkeeping, the call, the scopes) shrinks. This is the regime of a loaded
server, and where the headline numbers are measured: 64 and 256
connections.

With one connection, every request is a turn of its own: the kernel wakes
the process, one request is read, one response written, and the process
sleeps again. Most of the CPU time napi-http spends on such a request,
about 60%, is in the kernel, which no server can avoid. The gain is
smaller, about 1.3 times `node:http`, and the comparison with the leanest
servers turns on how much code a single request runs through.

## The order of the handlers

A batch also changes the order in which the application's code runs, and
for a framework this is the larger part of the gain. `node:http` handles a
request to its end before the next one: its socket is read, the parser
runs, then the handler, then the promises and the `process.nextTick()`
callbacks the handler queued, and only then is the next socket read.
napi-http runs the handlers of a batch one after the other, and what they
queued after them: the first step of every request, then the second step
of every request. The instructions are the same. Each piece of code is
used many times in a row before another evicts it from the caches of the
processor, so fewer of them miss.

Giving that order to `node:http`, with a preload that handles the requests
of one turn of the event loop together, makes Next.js on `node:http` as
fast as on napi-http, and gives Fastify 40% to two thirds of what
napi-http gives it, and Express a fifth to a quarter. The rest is the
server in Rust. The measurement log has the figures under
[What the order of the handlers is worth](../../benchmarks/README.md#what-the-order-of-the-handlers-is-worth).

How much this is worth depends on the processor. The figures come from one
with 256 KiB of second-level cache per core. In a simulation with 2 MiB,
most of the misses that the order avoids are gone in both orders, so a
framework should gain less there.

## Against uWebSockets.js

uWebSockets.js is a C++ server written for this job, and a fair measure of
what is possible from Node.js. On a hello world, on Linux with the local
transport and a profile-guided build, napi-http is level with it from four
connections up, or ahead of it by up to 26% depending on the client, over
the runs of the log. With one or two connections it is 3 to 12% behind
(12% on Node.js 26, where every batch needs a callback scope of its own
and it is also 4% behind at four connections),
and with pipelined requests 15 to 36% behind: hyper is a general
HTTP implementation, and a request goes through more instructions, and
above all more _different_ instructions, than in a parser made for one
server. That is a property of the choice of hyper (see
[How napi-http works](./architecture.md#the-protocols-underneath)), not
something a tuning pass removes.

It is behind in two more places. A 64 KiB upload whose handler drops the
body takes 33 µs of CPU against 19 to 22 (they are about level when the
handler keeps the body): a chunk here is a Buffer that stays valid, as on
`node:http`. And a plain build, without the profile, was 5 to 14% behind at
64 and 256 connections, and 17 to 31% behind at one to four, in the run
that measured both builds.

So nothing is given up under load, and that is all this comparison is
for. The reason to use napi-http is another, because the two servers are
not for the same applications. uWebSockets.js has an API of its own, and an application is
written for it. napi-http has the server API of `node:http` and
`node:http2`, so what is written for those (Express, Fastify, Next.js,
`ws`, socket.io) runs on it unchanged: see
[the compatibility layer](../reference/compat.md). And napi-http is a
Node-API addon, installed from npm with one prebuilt binary per platform
for every supported version of Node.js (see
[Platforms](../reference/platforms.md#platforms)), where uWebSockets.js is
a V8 addon with a binary for each version of Node.js it supports, installed
from its GitHub repository.

## What a profile-guided build is

The released binaries for Linux (glibc), Windows and macOS on Apple
silicon are profile-guided. The addon is built once with counters in it,
serves a training load that goes through every way of serving a request,
and is built again with the counts. The compiler then knows which branches
are taken and which functions call each other, and lays the code out so
that what a request runs through sits together.

The gain is 10 to 30% on a hello world, about a tenth for Fastify, and
close to nothing for an application like Next.js whose time is its own
JavaScript. It is largest with few connections, where the cost is the
amount of code a request touches. The binaries for Alpine and for macOS on
Intel are plain builds, because they are cross-compiled and the training
load has to run where the build happens.

## What the numbers do not say

- They are requests per second of servers that do almost nothing. An
  application that spends a millisecond in a database query per request
  will not get three times faster: napi-http removes the cost of the HTTP
  server, not the cost of the application.
- They are per core. More cores take more servers: on Linux several
  threads or processes listen on one port with `reusePort`, elsewhere a
  proxy goes in front (see
  [How to use more than one core](../how-to/use-more-cores.md)).
- They come from one machine. The method is described so that they can be
  repeated: see [How to benchmark](../how-to/benchmark.md).
