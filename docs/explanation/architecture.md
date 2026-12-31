# How napi-http works

napi-http keeps the programming model of Node.js, a handler called with a
request and a response, and moves everything around the handler into Rust:
accepting connections, TLS, parsing HTTP, framing responses, writing to
sockets. This page explains how the two halves meet, because that meeting
point is what the design is about.

## The problem: crossing from Rust to JavaScript is not free

An HTTP server in Rust on [tokio](https://tokio.rs) and
[hyper](https://hyper.rs) serves a hello world much faster than
`node:http`. Calling a JavaScript function from native code, though, costs
hundreds of instructions before the function does anything (scopes,
argument conversions, the microtask checkpoint), and a naive bridge makes
several such calls per request: one for the head, one per body chunk, one per header
set, one per write. A server built that way spends more in the bridge than
it saved in the parser.

So the rule that shapes napi-http is: **cross the boundary as few times as
possible, and carry as much as possible each time.**

## Batches

Requests do not go to JavaScript one by one. Rust serializes the heads of
the requests that are ready into one buffer, and calls JavaScript once with
it. JavaScript decodes the buffer, runs the handler for each request, and
the responses that the handlers gave before they returned go back to Rust
as the return of that same call, serialized in one buffer again.

A handler that answers at once, which is what most handlers of a benchmark
and many handlers of an application do, therefore costs a share of one call
in and nothing more: no call for its headers, none for its body, none for
its end. This is why throughput per core grows with the number of
connections: the more requests a turn brings, the less each one pays for
the crossing.

What does not fit that fast path falls back to something more general, and
pays for it only then:

- A handler that answers later (after a timer, a promise, a query) sends
  its response with a call of its own.
- A response written in parts gets a channel, created at the first
  `write()`.
- A request body is delivered as chunks, in batches as well; a request
  without a body causes no body traffic at all. On the plain server the
  chunks go to the `'data'` listeners and are kept nowhere. The
  compatibility layer keeps them in the request until they are read, as
  `node:http` does, so it tells Rust to stop reading a body whose request
  holds its high water mark, and to read it again when the handler has
  made room: what a client sends meanwhile stays with the client.
- A large Buffer of a response body is not copied into a batch: Rust keeps
  a reference to it and sends its memory as it is.

A batch is a run of bytes in which every field comes after its length, and
the two sides trust it differently. JavaScript writes no length that its
field cannot hold: what does not fit (a header name over 65,535 bytes, more
than 16,384 headers in a response) is refused where the application sets
it, with an error it can catch. Rust reads a batch of responses from its
first byte to its last before it acts on any of it, so a batch with an
error in it answers no request at all, and a response only answers a
request of the server that wrote it.

## Two transports

Where tokio runs is the other half of the design. There are two answers,
and a server uses one of them.

**The local transport** runs tokio on the JavaScript thread itself. libuv,
the event loop of Node.js, waits on tokio's own event queue; when sockets
are ready, one turn reads what the connections sent, calls JavaScript once
with all the requests, and writes the responses before it gives control
back to libuv. Nothing crosses a thread: no lock, no wake-up of another
thread, no queue between two cores. It is the default where it exists, on
Linux and macOS.

When a connection is alone, which is what one or two clients look like,
a batch of one request is pure overhead. In that case the handler runs
right where the request was read, inside the HTTP state machine, and its
response is written by the same pass over the connection. As soon as a turn
brings several requests, batching takes over again.

**The thread transport** runs tokio on a pool of threads of its own, as a
Rust server usually does. Connections, TLS and parsing happen there, on
other cores, and the requests are handed to the JavaScript thread in
batches through shared byte streams. Batch size and flush timing decide how
long a request waits for company. It exists everywhere, and it is the only
one on Windows, where tokio has nothing that libuv can wait on.

[The two servers and the two transports](./servers-and-transports.md) goes
into which to choose.

## Pipelines and writes

HTTP/1.1 clients may send several requests on a connection without waiting
for the answers. hyper handles them one at a time, in order. The local
transport holds the responses of such a run back and sends them with one
write, where a write per response would cost a system call each.

## The protocols underneath

HTTP/1.1 and HTTP/2 are hyper's. TLS is rustls with aws-lc-rs. HTTP/3 is
[h3](https://github.com/hyperium/h3) over
[quinn](https://github.com/quinn-rs/quinn), on a UDP socket next to the TCP
one. All of them deliver requests through the same batches, which is why a
handler cannot tell them apart except by `req.httpVersion`.

Using hyper is a choice with a cost: it is a general, careful HTTP
implementation, and it is larger than a parser written for one server. With
many connections that does not show; with one or two, a request runs
through more code than it would in a hand-written C++ server, and napi-http
is a little slower there (see
[Where the speed comes from](./performance.md)). In exchange, the protocol
handling is the one a large part of the Rust ecosystem runs in production.

## Where the code is

| Part                                     | Files                                                                                                                                       |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| Server, protocols, the thread transport  | `src/lib.rs`                                                                                                                                |
| The local transport                      | `src/local_loop.rs`, `src/local_loop/` (`batch.rs`: the bridge; `solo.rs`: a request that comes alone; `cork.rs`: the writes of a pipeline) |
| HTTP/3 server and client                 | `src/http3.rs`, `src/local_loop/http3.rs`                                                                                                   |
| The JavaScript side                      | `server.js` (entry), `transport.js` (which transport), `batched.js` (thread), `local-batched.js` (local)                                    |
| The `node:http` API                      | `compat/`                                                                                                                                   |
| Generated by napi-rs, not edited by hand | `index.js`, `index.d.ts`                                                                                                                    |
