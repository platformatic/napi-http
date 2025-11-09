// Node.js native HTTP "Hello World" benchmark server
import http from 'node:http'

const server = http.createServer((req, res) => {
  res.statusCode = 200
  res.setHeader('Content-Type', 'text/plain')
  res.end('Hello World')
})

const PORT = process.env.PORT || 3000
server.listen(PORT, () => {
  console.log(`Node.js HTTP server listening on port ${PORT}`)
})
