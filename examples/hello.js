'use strict'

// The smallest server: every request gets "Hello World".
//
//   node examples/hello.js
//   curl http://127.0.0.1:3000/

const { createServer } = require('../batched.js') // require('napi-http') in an application

const server = createServer((req, res) => {
  res.statusCode = 200
  res.setHeader('Content-Type', 'text/plain')
  res.end('Hello World')
})

// listen() and close() return promises
server.listen(Number(process.env.PORT ?? 3000), '127.0.0.1').then(() => {
  const { address, port } = server.address()
  console.log(`listening on http://${address}:${port}`)
})
