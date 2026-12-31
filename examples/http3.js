'use strict'

// HTTP/3: `http3: true` next to the key and the certificate. The server
// then also listens on the UDP port of the same number, and its HTTP/1.1
// and HTTP/2 responses carry an Alt-Svc header that tells browsers so.
//
//   node examples/http3.js
//   curl --cacert __test__/fixtures/ca-cert.pem -i https://localhost:3000/   # see Alt-Svc
//   curl --cacert __test__/fixtures/ca-cert.pem --http3 https://localhost:3000/   # a curl built with HTTP/3
//
// Node.js has no HTTP/3 client, so the package has a small one (http3.js):
// this example asks itself once with it.

const { readFileSync } = require('node:fs')
const { join } = require('node:path')
const { createServer } = require('../server.js')
const { connect } = require('../http3.js') // require('napi-http/http3.js')

const fixtures = join(__dirname, '..', '__test__', 'fixtures')
const key = readFileSync(join(fixtures, 'leaf-key.pem'))
const cert = readFileSync(join(fixtures, 'leaf-cert.pem'))
const ca = readFileSync(join(fixtures, 'ca-cert.pem'))

const server = createServer(
  (req, res) => {
    res.setHeader('Content-Type', 'text/plain')
    res.end(`Hello over HTTP/${req.httpVersion}`)
  },
  { key, cert, http3: true },
)

async function main() {
  await server.listen(Number(process.env.PORT ?? 3000), '127.0.0.1')
  const { port } = server.address()

  const session = await connect({ host: '127.0.0.1', port, servername: 'localhost', ca })
  const { status, body } = await session.request({ path: '/' })
  console.log(`the client got: ${status} ${await body.text()}`)
  await session.close()

  console.log(`listening on https://localhost:${port}`)
}

main()
