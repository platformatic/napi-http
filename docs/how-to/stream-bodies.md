# How to stream request and response bodies

This guide shows how to read an upload as it arrives and how to send a large
response without holding all of it in memory. It assumes a working server
on the plain API (`createServer` of `napi-http`).

## Read a request body as it arrives

The request emits `'data'` with each chunk, a Buffer, and `'end'` once the
body is complete. Nothing is buffered for you:

```js
createServer((req, res) => {
  let bytes = 0
  req.on('data', (chunk) => {
    bytes += chunk.length // count, hash, parse or forward the chunk here
  })
  req.on('end', () => {
    res.setHeader('Content-Type', 'application/json')
    res.end(JSON.stringify({ bytes }))
  })
})
```

To refuse bodies over a size, set `maxBodyBytes`: the server answers 413 and
closes the connection when a body exceeds it.

```js
createServer(handler, { maxBodyBytes: 10 * 1024 * 1024 })
```

A request without a body (`GET`, `HEAD`) still emits `'end'`. Answer it
without waiting for `'end'` when you can: it costs less.

## Answer before the body is in

A handler may answer at once, for instance a 401 for an upload it will not
take:

```js
createServer((req, res) => {
  if (!req.headers.authorization) {
    res.statusCode = 401
    res.end()
    return
  }
  // ...
})
```

The rest of the body still arrives as `'data'` events, then `'end'`, for
the listeners that want it. Nothing of it is kept.

## Send a response in parts

`res.write(chunk)` sends a part of the body; the head goes with the first
one. `res.end()` finishes the response.

```js
createServer((req, res) => {
  res.setHeader('Content-Type', 'text/plain')
  res.write('first part\n')
  setTimeout(() => res.end('last part\n'), 100)
})
```

On HTTP/1.1 such a response is sent with `Transfer-Encoding: chunked`.

## Send a large response to a slow client

`res.write()` returns `false` when the client is not keeping up: more than
about 1 MiB of the response is waiting to be sent. Stop writing then, and go
on when `'drain'` is emitted. A handler that does this holds a bounded part
of the response in memory, however slowly it is read.

```js
const { once } = require('node:events')

// chunks: anything that can be iterated, a stream included
async function send(res, chunks) {
  let left = false
  const gone = once(res, 'close').then(() => (left = true))
  for await (const chunk of chunks) {
    if (left) return
    if (!res.write(chunk)) await Promise.race([once(res, 'drain'), gone])
  }
  if (!left) res.end()
}
```

`'close'` on the response says that the client went away before the
response was complete: the function above stops producing it then, also
while it waits for `'drain'`.

## Send a large Buffer

Give it to `res.end()` or `res.write()` as it is. A Buffer of 8 KiB or more
(16 KiB on the local transport) is sent from where it is, without a copy.
As with `node:http`, do not write into that Buffer again until the response
has been sent.

## With the compatibility layer

The `req` and `res` of `napi-http/compat` are the streams of `node:http`:
`req.pipe()`, `stream.pipeline(source, res)` and `for await (const chunk of
req)` work as they do there. `write()` returns `false` later than on
`node:http` (see
[difference A7](../../compat/README.md#a7-write-returns-false-later)).

## Related

- [`examples/streaming.js`](../../examples/streaming.js), which runs.
- [Request and Response](../reference/server.md#request) in the reference.
