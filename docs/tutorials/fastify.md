# Build a Fastify API on napi-http

In this tutorial you will build a small JSON API with Fastify and serve it
with napi-http from the first line: Fastify will ask napi-http for its
server. By the end the API validates what it receives, logs each request,
and stops cleanly.

You need Node.js 22 or later and `curl`. You do not need to have done the
other tutorials.

## 1. Create the project

```bash
mkdir fastify-on-napi
cd fastify-on-napi
npm init -y
npm install fastify napi-http
```

## 2. Give Fastify its server

Create `app.js`:

```js
const fastify = require('fastify')
const { createServer } = require('napi-http/compat')

const app = fastify({
  // Fastify asks this function for its server, and gives it the handler
  serverFactory: (handler) => createServer(handler),
})

app.get('/', async () => {
  return {
    hello: 'world',
    // A server of napi-http says which transport it runs on
    servedBy: app.server.transport ? `napi-http (${app.server.transport})` : 'node:http',
  }
})

app.listen({ port: 3000, host: '127.0.0.1' }).then((address) => console.log(`listening on ${address}`))
```

Run it:

```bash
node app.js
```

```
listening on http://127.0.0.1:3000
```

In a second terminal:

```bash
curl http://127.0.0.1:3000/
```

```
{"hello":"world","servedBy":"napi-http (local)"}
```

Fastify is running on napi-http. On Windows the answer says `thread` in
place of `local`.

Stop the server with Ctrl+C before each of the next steps, and start it
again with `node app.js` after you have changed the file.

## 3. Add a route that validates its body

Add this to `app.js`, above the `app.listen` line:

```js
const items = []

app.post(
  '/items',
  {
    schema: {
      body: {
        type: 'object',
        required: ['name'],
        properties: {
          name: { type: 'string', minLength: 1 },
          quantity: { type: 'integer', minimum: 1, default: 1 },
        },
      },
    },
  },
  async (request, reply) => {
    const item = { id: items.length + 1, ...request.body }
    items.push(item)
    return reply.code(201).send(item)
  },
)
```

Restart the server and send it an item:

```bash
curl -i -X POST -H 'Content-Type: application/json' \
  -d '{"name":"tea","quantity":2}' http://127.0.0.1:3000/items
```

```
HTTP/1.1 201 Created
content-type: application/json; charset=utf-8
content-length: 34
connection: keep-alive
keep-alive: timeout=5
date: Wed, 30 Dec 2026 18:17:33 GMT

{"id":1,"name":"tea","quantity":2}
```

Now one that the schema refuses:

```bash
curl -X POST -H 'Content-Type: application/json' \
  -d '{"quantity":0}' http://127.0.0.1:3000/items
```

```
{"statusCode":400,"code":"FST_ERR_VALIDATION","error":"Bad Request","message":"body must have required property 'name'"}
```

Fastify read the body, parsed it and checked it against the schema, as it
does on `node:http`.

## 4. Read what you stored

Add a route with a parameter, above the `app.listen` line:

```js
app.get('/items/:id', async (request, reply) => {
  const item = items[Number(request.params.id) - 1]
  if (!item) return reply.code(404).send({ error: 'no such item' })
  return item
})
```

Restart the server, then store an item and read it back:

```bash
curl -X POST -H 'Content-Type: application/json' -d '{"name":"milk"}' http://127.0.0.1:3000/items
curl http://127.0.0.1:3000/items/1
curl http://127.0.0.1:3000/items/9
```

```
{"id":1,"name":"milk","quantity":1}
{"id":1,"name":"milk","quantity":1}
{"error":"no such item"}
```

The `quantity` you did not send came from the schema's default.

## 5. Log each request

Fastify's hooks work as usual. Add one above the `app.listen` line:

```js
app.addHook('onResponse', async (request, reply) => {
  console.log(`${request.method} ${request.url} ${reply.statusCode} in ${reply.elapsedTime.toFixed(1)} ms`)
})
```

Restart the server and repeat a request:

```bash
curl http://127.0.0.1:3000/
```

The first terminal now shows a line for it (your time will differ):

```
GET / 200 in 3.6 ms
```

## 6. Stop cleanly

Add this above the `app.listen` line:

```js
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, async () => {
    await app.close()
    console.log('closed')
  })
}
```

Restart the server, then press Ctrl+C:

```
listening on http://127.0.0.1:3000
^Cclosed
```

`app.close()` waited for napi-http to finish the requests in flight and to
free the port before the process ended.

## 7. Compare with `node:http`

Remove the `serverFactory` option from `app.js`, so that the application
starts with `const app = fastify({})`, and run it again:

```bash
node app.js
curl http://127.0.0.1:3000/
```

```
{"hello":"world","servedBy":"node:http"}
```

The routes, the schema and the hook did not change: only the server did.
Put the `serverFactory` option back.

## What you built

A Fastify API that napi-http serves: routes, schema validation, a hook and
a clean stop, with one option that decides what listens on the port.

## Where to go next

- An application you cannot edit runs on napi-http too, with a preload:
  [How to run an existing application on napi-http](../how-to/run-existing-apps.md).
- [The compatibility layer](../reference/compat.md) lists what
  `napi-http/compat` exports and the options of its `createServer`.
- [Differences from `node:http`](../../compat/README.md) lists what the
  compatibility layer does not do like Node.js.
- [The two servers and the two transports](../explanation/servers-and-transports.md)
  explains what `local` and `thread` mean.
