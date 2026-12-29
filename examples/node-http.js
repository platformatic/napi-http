'use strict'

// An application written for node:http, with nothing of napi-http in it.
// The preload serves it through napi-http all the same:
//
//   node examples/node-http.js                              # node:http
//   node -r ./compat/register.js examples/node-http.js      # napi-http
//   NAPI_HTTP_TRANSPORT=thread node -r ./compat/register.js examples/node-http.js
//
// In an application: node -r napi-http/compat/register app.js. Express,
// Fastify, Next.js, ws and socket.io run this way (see frameworks/).

const http = require('node:http')

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`)
  res.writeHead(200, { 'Content-Type': 'application/json' })
  res.end(
    JSON.stringify({
      // The compat server is not node's http.Server
      served: server.constructor.name === 'Server' ? 'node:http' : 'napi-http',
      path: url.pathname,
      query: Object.fromEntries(url.searchParams),
    }),
  )
})

server.listen(Number(process.env.PORT ?? 3000), '127.0.0.1', () => {
  const { address, port } = server.address()
  console.log(`listening on http://${address}:${port}`)
})
