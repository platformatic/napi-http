const http = require('http')

// Identical workload to napi-http-batched-streaming.js for fair comparison
const server = http.createServer((req, res) => {
  req.on('end', () => {
    // Simulate processing a larger response (same as napi-http)
    const data = 'Hello from napi-http streaming! '.repeat(10) // ~330 bytes

    // Write response in multiple chunks to test streaming
    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')

    // Split into multiple writes (each ~50 bytes) - same as napi-http
    const chunkSize = 50
    for (let i = 0; i < data.length; i += chunkSize) {
      res.write(data.slice(i, i + chunkSize))
    }

    res.end()
  })

  req.resume() // Consume any request body
})

const port = process.env.PORT || 3000
server.listen(port, () => {
  console.log(`Node.js HTTP streaming server listening on port ${port}`)
})
