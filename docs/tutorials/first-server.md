# Build your first server

In this tutorial you will build a small HTTP server with napi-http, one step
at a time: it will answer a greeting, serve JSON on a route, read a request
body, send a response in parts, and stop without dropping a request. You
will check every step with `curl`.

You need Node.js 22 or later, `curl`, and a terminal on Linux, macOS or
Windows. You do not need to know Rust, and you do not need to have used
napi-http before.

## 1. Create the project

Make a folder, and install napi-http in it:

```bash
mkdir first-server
cd first-server
npm init -y
npm install napi-http
```

The package brings a prebuilt binary for your platform: nothing is compiled.

## 2. Answer a request

Create a file named `app.js`:

```js
const { createServer } = require('napi-http')

const server = createServer((req, res) => {
  res.setHeader('Content-Type', 'text/plain')
  res.end('Hello World\n')
})

server.listen(3000, '127.0.0.1').then(() => {
  const { address, port } = server.address()
  console.log(`listening on http://${address}:${port}`)
})
```

Start it:

```bash
node app.js
```

It prints:

```
listening on http://127.0.0.1:3000
```

In a second terminal, ask it:

```bash
curl -i http://127.0.0.1:3000/
```

```
HTTP/1.1 200 OK
content-type: text/plain
content-length: 12
date: ...

Hello World
```

The function you gave to `createServer()` is the handler. It runs for every
request, with the request (`req`) and the response (`res`). Notice that
`listen()` returns a promise: the port is open when it resolves.

Stop the server with Ctrl+C. You will restart it after each of the next
steps.

## 3. Serve JSON on a route

A handler decides what to do from `req.method` and `req.url`. Replace the
handler in `app.js`, so that the file reads:

```js
const { createServer } = require('napi-http')

const server = createServer((req, res) => {
  if (req.method === 'GET' && req.url === '/time') {
    res.setHeader('Content-Type', 'application/json')
    res.end(JSON.stringify({ now: new Date().toISOString() }) + '\n')
    return
  }

  res.statusCode = 404
  res.setHeader('Content-Type', 'text/plain')
  res.end('Not Found\n')
})

server.listen(3000, '127.0.0.1').then(() => {
  const { address, port } = server.address()
  console.log(`listening on http://${address}:${port}`)
})
```

Restart the server and try both answers:

```bash
curl http://127.0.0.1:3000/time
```

```
{"now":"2026-12-30T18:00:00.000Z"}
```

```bash
curl -i http://127.0.0.1:3000/nothing
```

```
HTTP/1.1 404 Not Found
...

Not Found
```

## 4. Read a request body

A request body arrives in pieces, as `'data'` events, and `'end'` says that
it is complete. Add this route above the 404 answer:

```js
if (req.method === 'POST' && req.url === '/echo') {
  const chunks = []
  req.on('data', (chunk) => chunks.push(chunk))
  req.on('end', () => {
    const body = Buffer.concat(chunks)
    res.setHeader('Content-Type', 'application/json')
    res.end(JSON.stringify({ bytes: body.length, text: body.toString() }) + '\n')
  })
  return
}
```

Restart the server and send it a body:

```bash
curl -d 'hello napi-http' http://127.0.0.1:3000/echo
```

```
{"bytes":15,"text":"hello napi-http"}
```

## 5. Send a response in parts

`res.write()` sends a part of the body at once, and `res.end()` finishes the
response. Add this route above the 404 answer:

```js
if (req.method === 'GET' && req.url === '/ticks') {
  res.setHeader('Content-Type', 'text/plain')
  let tick = 0
  const timer = setInterval(() => {
    res.write(`tick ${++tick}\n`)
    if (tick === 5) {
      clearInterval(timer)
      res.end()
    }
  }, 200)
  return
}
```

Restart the server. The `-N` option makes `curl` print what it receives as
it arrives:

```bash
curl -N http://127.0.0.1:3000/ticks
```

The five lines appear one after the other, over a second:

```
tick 1
tick 2
tick 3
tick 4
tick 5
```

## 6. Stop without dropping a request

`server.close()` stops accepting connections, waits for the requests that
are being answered, and resolves when they are done. Add this at the end of
`app.js`:

```js
process.once('SIGINT', async () => {
  console.log('closing')
  await server.close()
  console.log('closed')
})
```

Restart the server. Start the slow request in the second terminal, and press
Ctrl+C in the first one while the ticks are arriving:

```bash
curl -N http://127.0.0.1:3000/ticks
```

The server prints `closing`, the five ticks still arrive, and only then
does it print `closed` and exit.

## What you built

A server that routes on the method and the URL, answers text and JSON,
reads a request body as it arrives, streams a response, and shuts down
cleanly. Along the way you used the whole surface of the plain server:
`createServer()`, `listen()`, `address()`, `close()`, and the `req` and
`res` of a handler.

Where to go next:

- [Run an Express application on napi-http](./existing-app.md), if you
  already have an application written for `node:http` or a framework.
- [How to serve HTTPS and HTTP/2](../how-to/serve-https.md).
- [The server API](../reference/server.md), for every option, property and
  event.
- [How napi-http works](../explanation/architecture.md), for what happens
  between the network and your handler.
