'use strict'

// Bodies as streams, both ways.
//
//   node examples/streaming.js
//   curl --data-binary @some-file http://127.0.0.1:3000/upload   # counts the bytes
//   curl -N http://127.0.0.1:3000/ticks                          # five lines, one every 100 ms

const { createServer } = require('../batched.js')

const server = createServer((req, res) => {
  if (req.method === 'POST' && req.url === '/upload') {
    // A request body arrives as 'data' events and ends with 'end'. Nothing
    // is buffered for you: count, hash or forward the chunks as they come.
    let bytes = 0
    req.on('data', (chunk) => (bytes += chunk.length))
    req.on('end', () => {
      res.setHeader('Content-Type', 'application/json')
      res.end(JSON.stringify({ bytes }))
    })
    return
  }

  if (req.url === '/ticks') {
    // A response written in parts is sent in parts (chunked on HTTP/1.1)
    res.setHeader('Content-Type', 'text/plain')
    let tick = 0
    const timer = setInterval(() => {
      res.write(`tick ${++tick}\n`)
      if (tick === 5) {
        clearInterval(timer)
        res.end()
      }
    }, 100)
    return
  }

  res.statusCode = 404
  res.end('Not Found')
})

server.listen(Number(process.env.PORT ?? 3000), '127.0.0.1').then(() => {
  const { address, port } = server.address()
  console.log(`listening on http://${address}:${port}`)
})
