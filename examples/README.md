# Examples

Each example is one file that runs from a checkout of this repository, after `npm install` and `npm run build`. It listens on `PORT` (default 3000) and prints its address.

| File                                           | What it shows                                                                                    |
| ---------------------------------------------- | ------------------------------------------------------------------------------------------------ |
| [`hello.js`](hello.js)                         | The smallest server                                                                              |
| [`streaming.js`](streaming.js)                 | A request body read as it arrives, and a response written in parts                               |
| [`https.js`](https.js)                         | HTTPS with a key and a certificate; HTTP/2 for the clients that offer it                         |
| [`http3.js`](http3.js)                         | HTTP/3 on the same port number, and the package's HTTP/3 client                                  |
| [`node-http.js`](node-http.js)                 | An application written for `node:http`, served by napi-http through the preload, without changes |
| [`websocket.js`](websocket.js)                 | `ws` on the `node:http` compat server                                                            |
| [`graceful-shutdown.js`](graceful-shutdown.js) | Stopping on `SIGTERM` without dropping the requests in flight                                    |

```bash
node examples/hello.js
curl http://127.0.0.1:3000/
```

In an application, replace `require('../server.js')` with `require('napi-http')`, `require('../compat/index.js')` with `require('napi-http/compat')`, and `require('../http3.js')` with `require('napi-http/http3.js')`.

`__test__/examples.spec.ts` runs every example and checks what it answers, so an example that stops working fails the tests.

## Which server to use

- **`createServer` from `napi-http`**: the fastest. `req` and `res` cover the common part of the `node:http` API: `method`, `url`, `headers`, `'data'` and `'end'`, `statusCode`, `setHeader()`, `write()`, `end()`. `listen()` and `close()` return promises.
- **`napi-http/compat`**, or the preload `node -r napi-http/compat/register`: the whole `node:http` API (`IncomingMessage`, `ServerResponse`, sockets, `'upgrade'`, `'clientError'`), for frameworks and existing applications. It costs some throughput against the plain server. [`compat/README.md`](../compat/README.md) lists the differences from `node:http` that remain.
- **The transport** under either of them: the local one by default on Linux and macOS (all of a server's work on the JavaScript thread, with no thread to cross: one core per server, so a process per core for more), the thread one on Windows (connections served on tokio's thread pool). `transport: 'thread'` in a server's options or `NAPI_HTTP_TRANSPORT=thread` for a process picks the other; the main [README](../README.md#transports) says when.

## Getting the speed

- Answer in one go when you can. `res.end(body)` with everything in it leaves as one write with a `Content-Length`. A response written in parts costs a channel per request.
- Set the headers that are the same for every response once per response with `setHeader()`, with the same spelling each time: repeated names and values are recognised and not encoded again.
- A request without a body (`GET`, `HEAD`) costs no body event at all. Do not wait for `'end'` on such a request before answering if you do not need to.
- On machines with many cores, raise `shards` (independent request streams between Rust and JavaScript). One is right up to about four cores.
- Keep `collectStats` off in production. It is for looking at the batching (`server.getStatsSummary()`).
- Measure with `wrk` or `oha`, with the client pinned to other cores than the server (`taskset`). One `autocannon` process tops out near 50,000 requests a second and then measures itself. See [`benchmarks/README.md`](../benchmarks/README.md).
- HTTP/3 costs more CPU per request than HTTP/1.1 over TCP: QUIC runs in user space and encrypts every packet. Offer it for the clients it helps (lossy and mobile networks), next to HTTP/1.1 and HTTP/2 on the same port.
