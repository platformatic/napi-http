// napi-http batched "Hello World" benchmark server
import { createServer } from '../lib/batched.js'

const server = createServer((req, res) => {
  res.statusCode = 200
  res.setHeader('Content-Type', 'text/plain')

  req.on('end', () => {
    res.end('Hello World')
  })
})

function logStats() {
  console.log('\n' + server.getStatsSummary())
}

process.on('SIGINT', async () => {
  logStats()
  await server.close()
  process.exit(0)
})

process.on('SIGTERM', async () => {
  logStats()
  await server.close()
  process.exit(0)
})

const PORT = parseInt(process.env.PORT || '3002', 10)
server.listen(PORT, '127.0.0.1').then(() => {
  const addr = server.address()
  console.log(`napi-http-batched server listening on port ${addr.port}`)
})
