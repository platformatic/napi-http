# Run an Express application on napi-http

In this tutorial you will write a small Express application, run it on
`node:http` as usual, and then serve the same file through napi-http without
changing a line of it. At each step the application itself will tell you
what is serving it.

You need Node.js 22 or later and `curl`. You do not need to have done
[the first tutorial](./first-server.md).

## 1. Create the project

```bash
mkdir express-on-napi
cd express-on-napi
npm init -y
npm install express napi-http
```

## 2. Write the application

Create `app.js`. Nothing in it mentions napi-http:

```js
const express = require('express')

const app = express()

app.get('/', (req, res) => {
  res.json({
    hello: 'world',
    // A server of napi-http says which transport it runs on
    servedBy: server.transport ? `napi-http (${server.transport})` : 'node:http',
  })
})

const server = app.listen(3000, '127.0.0.1', () => {
  console.log('listening on http://127.0.0.1:3000')
})
```

## 3. Run it on `node:http`

```bash
node app.js
```

In a second terminal:

```bash
curl http://127.0.0.1:3000/
```

```
{"hello":"world","servedBy":"node:http"}
```

This is Express as you know it. Stop it with Ctrl+C.

## 4. Run it on napi-http

Start the same file with the preload of napi-http:

```bash
node -r napi-http/compat/register app.js
```

Ask again:

```bash
curl http://127.0.0.1:3000/
```

On Linux and macOS the answer is:

```
{"hello":"world","servedBy":"napi-http (local)"}
```

On Windows it says `napi-http (thread)`.

The preload replaced what `http.createServer()` returns, which is what
`app.listen()` calls: Express got a server with the API of `node:http`, and
the connections, the parsing and the writing now happen in Rust. Your
routes, your middleware and the `req` and `res` they receive are those of
Express, unchanged.

Stop it with Ctrl+C.

## 5. Pick the other transport

A server of napi-http runs on one of two transports. An environment variable
picks one for the whole process:

```bash
NAPI_HTTP_TRANSPORT=thread node -r napi-http/compat/register app.js
```

On Windows, in PowerShell: `$env:NAPI_HTTP_TRANSPORT = 'thread'`, then the
`node` command.

```bash
curl http://127.0.0.1:3000/
```

```
{"hello":"world","servedBy":"napi-http (thread)"}
```

Stop it with Ctrl+C.

## 6. Make it the way the application starts

Put the preload in the `start` script of `package.json`:

```json
{
  "scripts": {
    "start": "node -r napi-http/compat/register app.js"
  }
}
```

```bash
npm start
```

`curl http://127.0.0.1:3000/` answers `napi-http` again.

## What you did

You served an unchanged Express application through napi-http, saw it run on
both transports, and made that the way it starts. The same preload works
for Fastify, Next.js, `ws`, socket.io, and applications written for
`node:http` directly.

Where to go next:

- [How to run an existing application on napi-http](../how-to/run-existing-apps.md):
  Fastify, Next.js, and using the compat server without the preload.
- [Differences from `node:http`](../../compat/README.md): the short list of
  behaviours that are not the same.
- [The two servers and the two transports](../explanation/servers-and-transports.md):
  what the preload gave you, and which transport to prefer.
