import { createServer } from '../index.js'

const PORT = parseInt(process.env.PORT || '3001', 10)
const server = createServer()

await server.listen(PORT, '127.0.0.1')

console.log(`napi-http (polling) server listening on port ${PORT}`)

// Handle requests with polling API
while (true) {
  const request = await server.nextRequest()
  if (!request) break  // Server closed

  // Send response
  await request.respond(200, 'Hello World', {
    'Content-Type': 'text/plain',
  })
}
