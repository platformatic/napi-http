# Where the speed comes from

napi-http serves a hello world at about four times the rate of `node:http`
on one core, and frameworks at about twice. This page explains where that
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
smaller, about 1.5 times `node:http`, and the comparison with the leanest servers turns on how much
code a single request runs through.

## Against uWebSockets.js

uWebSockets.js is a C++ server written for this job, and a fair measure of
what is possible from Node.js. From four connections up, napi-http is level
with it or ahead on a hello world, and ahead on responses with many
headers, on JSON, on streamed responses and over TLS. With one or two
connections it is about 8% behind, and with pipelined requests further
behind: hyper is a general HTTP implementation, and a request goes through
more instructions, and above all more _different_ instructions, than in a
parser made for one server. That is a property of the choice of hyper (see
[How napi-http works](./architecture.md#the-protocols-underneath)), not
something a tuning pass removes.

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
  will not get four times faster: napi-http removes the cost of the HTTP
  server, not the cost of the application.
- They are per core. `node:http` can share a port between the processes of
  a cluster; napi-http needs a proxy in front for that (see
  [How to use more than one core](../how-to/use-more-cores.md)).
- They come from one machine. The method is described so that they can be
  repeated: see [How to benchmark](../how-to/benchmark.md).
