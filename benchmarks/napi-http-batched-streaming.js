const { createServer } = require('../lib/batched.js')

// Keep server at module level to prevent garbage collection
const server = createServer((req, res) => {
  // For now, request body streaming isn't implemented yet (Phase 2)
  // So we'll focus on response streaming which is what we just implemented

  req.on('end', () => {
    // Simulate processing a larger response
    const data = 'Hello from napi-http streaming! '.repeat(10) // ~330 bytes

    // Write response in multiple chunks to test batching
    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')

    // Split into multiple writes (each ~50 bytes)
    const chunkSize = 50
    for (let i = 0; i < data.length; i += chunkSize) {
      res.write(data.slice(i, i + chunkSize))
    }

    res.end()
  })
})

const port = parseInt(process.env.PORT || '3002', 10)

;(async () => {
  await server.listen(port)
  console.log(`napi-http-batched streaming server listening on port ${port}`)
})()
