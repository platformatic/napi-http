'use strict'

// HTTPS: give the server a key and a certificate, as PEM. Clients that
// offer HTTP/2 (ALPN) get HTTP/2, the others HTTP/1.1.
//
//   node examples/https.js
//   curl --cacert __test__/fixtures/ca-cert.pem https://localhost:3000/
//   curl --cacert __test__/fixtures/ca-cert.pem --http1.1 https://localhost:3000/

const { readFileSync } = require('node:fs')
const { join } = require('node:path')
const { createServer } = require('../batched.js')

// A certificate for "localhost", signed by the test CA of this repository
const fixtures = join(__dirname, '..', '__test__', 'fixtures')
const key = readFileSync(join(fixtures, 'leaf-key.pem'))
const cert = readFileSync(join(fixtures, 'leaf-cert.pem'))

const server = createServer(
  (req, res) => {
    res.setHeader('Content-Type', 'text/plain')
    res.end(`Hello over HTTP/${req.httpVersion}`)
  },
  { key, cert },
)

server.listen(Number(process.env.PORT ?? 3000), '127.0.0.1').then(() => {
  const { port } = server.address()
  console.log(`listening on https://localhost:${port}`)
})
