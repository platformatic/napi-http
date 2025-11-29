// napi-http "Hello World" benchmark server
import { createServer } from '../batched.js'

const server = createServer((_req, res) => {
  res.statusCode = 200
  res.setHeader('Content-Type', 'text/plain')
  res.end('Hello World')
})

const PORT = parseInt(process.env.PORT || '3001', 10)
server.listen(PORT, '127.0.0.1').then(() => {
  const addr = server.address()
  console.log(`napi-http server listening on port ${addr.port}`)
})
