import { test } from 'node:test'
import assert from 'node:assert'

import {
  createServer,
  HeaderParser,
  BodyParser,
  serializeResponseHeaders,
  serializeResponseBodies,
} from '../lib/batched.js'

test('creates HTTP server and handles basic request', async () => {
  const server = createServer((req, res) => {
    assert.strictEqual(req.method, 'GET')
    assert.strictEqual(req.url, '/')
    assert(typeof req.headers === 'object')

    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')
    res.end('Hello World')
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port
  assert(typeof port === 'number')
  assert(port > 0)

  const response = await fetch(`http://127.0.0.1:${port}/`)
  assert.strictEqual(response.status, 200)
  assert.strictEqual(response.headers.get('content-type'), 'text/plain')

  const text = await response.text()
  assert.strictEqual(text, 'Hello World')

  await server.close()
})

test('handles multiple concurrent requests', async () => {
  let requestCount = 0

  const server = createServer((_req, res) => {
    requestCount++
    res.statusCode = 200
    res.setHeader('Content-Type', 'application/json')
    res.end(JSON.stringify({ count: requestCount }))
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  // Make 10 concurrent requests
  const requests = []
  for (let i = 0; i < 10; i++) {
    requests.push(fetch(`http://127.0.0.1:${port}/`))
  }

  const responses = await Promise.all(requests)

  for (const response of responses) {
    assert.strictEqual(response.status, 200)
    const data = await response.json()
    assert(data.count > 0 && data.count <= 10)
  }

  assert.strictEqual(requestCount, 10)

  await server.close()
})

test('handles different HTTP methods', async () => {
  const receivedMethods = []

  const server = createServer((req, res) => {
    receivedMethods.push(req.method)
    res.statusCode = 200
    res.end('OK')
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  await fetch(`http://127.0.0.1:${port}/`, { method: 'GET' })
  await fetch(`http://127.0.0.1:${port}/`, { method: 'POST', body: 'test' })
  await fetch(`http://127.0.0.1:${port}/`, { method: 'PUT', body: 'test' })
  await fetch(`http://127.0.0.1:${port}/`, { method: 'DELETE' })

  assert.deepStrictEqual(receivedMethods, ['GET', 'POST', 'PUT', 'DELETE'])

  await server.close()
})

test('parses request headers correctly', async () => {
  const server = createServer((req, res) => {
    assert.strictEqual(req.headers['content-type'], 'application/json')
    assert.strictEqual(req.headers['user-agent'], 'test-client')
    assert.strictEqual(req.headers['x-custom-header'], 'custom-value')

    res.statusCode = 200
    res.end('OK')
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  await fetch(`http://127.0.0.1:${port}/`, {
    headers: {
      'Content-Type': 'application/json',
      'User-Agent': 'test-client',
      'X-Custom-Header': 'custom-value',
    },
  })

  await server.close()
})

test('sets response headers correctly', async () => {
  const server = createServer((_req, res) => {
    res.statusCode = 201
    res.setHeader('Content-Type', 'application/json')
    res.setHeader('X-Custom-Header', 'custom-value')
    res.setHeader('X-Multiple-Values', 'value1, value2')
    res.end('{"success":true}')
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)

  assert.strictEqual(response.status, 201)
  assert.strictEqual(response.headers.get('content-type'), 'application/json')
  assert.strictEqual(response.headers.get('x-custom-header'), 'custom-value')
  assert.strictEqual(response.headers.get('x-multiple-values'), 'value1, value2')

  const data = await response.json()
  assert.deepStrictEqual(data, { success: true })

  await server.close()
})

// =============================================================================
// Parser Tests
// =============================================================================

test('HeaderParser parses single request header event', () => {
  const parser = new HeaderParser()

  // Build a header event buffer manually
  // Format: [request_id: u64, flags: u8 (bit0 = hasBody), method_len: u8, method, url_len: u16, url, header_count: u16, headers...]
  // No magic or count - self-delimiting, parse until exhausted
  const buffer = Buffer.alloc(256)
  let offset = 0

  // Request ID (BigUInt64)
  buffer.writeBigUInt64LE(BigInt(12345), offset)
  offset += 8

  // Flags: no body
  buffer.writeUInt8(0, offset)
  offset += 1

  // Method
  const method = 'GET'
  buffer.writeUInt8(method.length, offset)
  offset += 1
  buffer.write(method, offset, 'utf8')
  offset += method.length

  // URL
  const url = '/test'
  buffer.writeUInt16LE(url.length, offset)
  offset += 2
  buffer.write(url, offset, 'utf8')
  offset += url.length

  // Header count
  buffer.writeUInt16LE(1, offset)
  offset += 2

  // Header: content-type: text/plain
  const headerName = 'content-type'
  buffer.writeUInt8(headerName.length, offset)
  offset += 1
  buffer.write(headerName, offset, 'utf8')
  offset += headerName.length

  const headerValue = 'text/plain'
  buffer.writeUInt16LE(headerValue.length, offset)
  offset += 2
  buffer.write(headerValue, offset, 'utf8')
  offset += headerValue.length

  const events = parser.parse(buffer.subarray(0, offset))
  assert.strictEqual(events.length, 1)
  // Parser returns Number, not BigInt
  assert.strictEqual(Number(events[0].requestId), 12345)
  assert.strictEqual(events[0].method, 'GET')
  assert.strictEqual(events[0].url, '/test')
  assert.strictEqual(events[0].hasBody, false)
  // rawHeaders is a flat array: ['name', 'value', 'name2', 'value2']
  assert.deepStrictEqual(events[0].rawHeaders, ['content-type', 'text/plain'])
})

// Serialize one request-head event in the native wire format
function headerEvent(method: string, url: string, headers: [string, string][]): Buffer {
  const parts = [Buffer.alloc(8), Buffer.from([0, method.length]), Buffer.from(method)]
  const urlLen = Buffer.alloc(2)
  urlLen.writeUInt16LE(url.length)
  const count = Buffer.alloc(2)
  count.writeUInt16LE(headers.length)
  parts.push(urlLen, Buffer.from(url), count)
  for (const [name, value] of headers) {
    const valueLen = Buffer.alloc(2)
    valueLen.writeUInt16LE(value.length)
    parts.push(Buffer.from([name.length]), Buffer.from(name), valueLen, Buffer.from(value))
  }
  return Buffer.concat(parts)
}

test('HeaderParser string caches never return a different string', () => {
  const parser = new HeaderParser()
  // Each input shares length and leading bytes with a cached common value
  // (PATCH, /health, /api, x-forwarded-for) but differs afterwards
  const cases: [string, string, string][] = [
    ['PURGE', '/hi?x=1', 'x-forwarded-ssl'],
    ['PATCH', '/abc', 'user-agenX'],
    ['POSX', '/', 'accexx'],
  ]
  for (const [method, url, header] of cases) {
    const [event] = parser.parse(headerEvent(method, url, [[header, 'v']]))
    assert.strictEqual(event.method, method)
    assert.strictEqual(event.url, url)
    assert.strictEqual(event.rawHeaders[0], header)
  }

  // Cached values still resolve
  const [event] = parser.parse(headerEvent('PATCH', '/health', [['x-forwarded-for', 'v']]))
  assert.deepStrictEqual([event.method, event.url, event.rawHeaders[0]], ['PATCH', '/health', 'x-forwarded-for'])
})

test('requests reach the handler with their real method, url and header names', async (t) => {
  const server = createServer((req, res) => {
    res.end(JSON.stringify([req.method, req.url, req.headers['x-forwarded-ssl'] ?? null]))
  })
  await server.listen(0, '127.0.0.1')
  t.after(() => server.close())

  const response = await fetch(`http://127.0.0.1:${server.address().port}/hi?x=1`, {
    method: 'PURGE',
    headers: { 'x-forwarded-ssl': 'on' },
  })
  assert.deepStrictEqual(await response.json(), ['PURGE', '/hi?x=1', 'on'])
})

test('BodyParser parses body chunks and end signals', () => {
  const parser = new BodyParser()

  // Build a body event buffer manually
  // Format: [request_id: u64, len: u32, data]...
  // No magic or count - self-delimiting, parse until exhausted
  const buffer = Buffer.alloc(256)
  let offset = 0

  // Event 1: Body data
  buffer.writeBigUInt64LE(BigInt(12345), offset)
  offset += 8
  const bodyData = Buffer.from('Hello World')
  buffer.writeUInt32LE(bodyData.length, offset)
  offset += 4
  bodyData.copy(buffer, offset)
  offset += bodyData.length

  // Event 2: End signal (len=0)
  buffer.writeBigUInt64LE(BigInt(12345), offset)
  offset += 8
  buffer.writeUInt32LE(0, offset)
  offset += 4

  const events = parser.parse(buffer.subarray(0, offset))
  assert.strictEqual(events.length, 2)

  // First event is data (parser returns Number, not BigInt)
  assert.strictEqual(Number(events[0].requestId), 12345)
  assert.strictEqual(events[0].len, 11)
  assert.strictEqual(events[0].data.toString(), 'Hello World')

  // Second event is end (len=0)
  assert.strictEqual(Number(events[1].requestId), 12345)
  assert.strictEqual(events[1].len, 0)
  assert.strictEqual(events[1].data, null)
})

// =============================================================================
// Serializer Tests
// =============================================================================

test('serializeResponseHeaders creates valid buffer', () => {
  const events = [
    {
      requestId: BigInt(12345),
      statusCode: 200,
      headers: {
        'content-type': 'text/plain',
        'x-custom': 'value',
      },
    },
  ]

  const buffer = serializeResponseHeaders(events)

  // No magic or count - format is: [request_id: u64, status: u16, header_count: u16, headers...]

  // Verify request ID (offset 0)
  assert.strictEqual(buffer.readBigUInt64LE(0), BigInt(12345))

  // Verify status code (offset 8)
  assert.strictEqual(buffer.readUInt16LE(8), 200)

  // Verify header count (offset 10)
  assert.strictEqual(buffer.readUInt16LE(10), 2)
})

test('serializeResponseBodies creates valid buffer with data', () => {
  const events = [
    {
      requestId: BigInt(12345),
      len: 11,
      data: Buffer.from('Hello World'),
    },
  ]

  const buffer = serializeResponseBodies(events)

  // No magic or count - format is: [request_id: u64, len: u32, data]...

  // Verify request ID (offset 0)
  assert.strictEqual(buffer.readBigUInt64LE(0), BigInt(12345))

  // Verify length (offset 8)
  assert.strictEqual(buffer.readUInt32LE(8), 11)

  // Verify data (offset 12)
  const data = buffer.subarray(12, 23)
  assert.strictEqual(data.toString(), 'Hello World')
})

test('serializeResponseBodies creates end signal with len=0', () => {
  const events = [
    {
      requestId: BigInt(12345),
      len: 0,
      data: null,
    },
  ]

  const buffer = serializeResponseBodies(events)

  // No magic or count - format is: [request_id: u64, len: u32]

  // Verify request ID (offset 0)
  assert.strictEqual(buffer.readBigUInt64LE(0), BigInt(12345))

  // Verify length is 0 (end signal) (offset 8)
  assert.strictEqual(buffer.readUInt32LE(8), 0)

  // Total buffer size should be 12 bytes (8+4) - no magic/count overhead
  assert.strictEqual(buffer.length, 12)
})

// =============================================================================
// Request Body Tests
// =============================================================================

test('handles POST request with body', async () => {
  let receivedBody = ''

  const server = createServer((req, res) => {
    assert.strictEqual(req.method, 'POST')

    const chunks: Buffer[] = []
    req.on('data', (chunk: Buffer) => {
      chunks.push(chunk)
    })
    req.on('end', () => {
      receivedBody = Buffer.concat(chunks).toString()
      res.statusCode = 200
      res.end('Received: ' + receivedBody)
    })
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`, {
    method: 'POST',
    body: 'Hello from client',
  })

  assert.strictEqual(response.status, 200)
  const text = await response.text()
  assert.strictEqual(text, 'Received: Hello from client')
  assert.strictEqual(receivedBody, 'Hello from client')

  await server.close()
})

test('handles large request body', async () => {
  let receivedLength = 0

  const server = createServer((req, res) => {
    const chunks: Buffer[] = []
    req.on('data', (chunk: Buffer) => {
      chunks.push(chunk)
    })
    req.on('end', () => {
      receivedLength = Buffer.concat(chunks).length
      res.statusCode = 200
      res.end(`Received ${receivedLength} bytes`)
    })
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  // Send 10KB of data
  const largeBody = 'x'.repeat(10240)

  const response = await fetch(`http://127.0.0.1:${port}/`, {
    method: 'POST',
    body: largeBody,
  })

  assert.strictEqual(response.status, 200)
  const text = await response.text()
  assert.strictEqual(text, 'Received 10240 bytes')
  assert.strictEqual(receivedLength, 10240)

  await server.close()
})

// =============================================================================
// Streaming Response Tests
// =============================================================================

test('handles streaming response with multiple writes', async () => {
  const server = createServer((_req, res) => {
    res.statusCode = 200
    res.setHeader('Content-Type', 'text/plain')
    res.write('chunk1')
    res.write('chunk2')
    res.write('chunk3')
    res.end()
  })

  await server.listen(0, '127.0.0.1')

  const port = server.address().port

  const response = await fetch(`http://127.0.0.1:${port}/`)

  assert.strictEqual(response.status, 200)
  const text = await response.text()
  assert.strictEqual(text, 'chunk1chunk2chunk3')

  await server.close()
})

// The read loops reuse their buffers: native code writes the next read into
// the buffer a partial event was left in before that event is completed
test('parser leftovers survive the reuse of the read buffer', () => {
  const head = headerEvent('POST', '/upload', [['content-type', 'text/plain']])
  const headers = new HeaderParser()
  const headRead = Buffer.from(head.subarray(0, 20))
  assert.deepStrictEqual(headers.parse(headRead), [])
  headRead.fill(0xff)
  const [event] = headers.parse(Buffer.from(head.subarray(20)))
  assert.strictEqual(event.method, 'POST')
  assert.strictEqual(event.url, '/upload')
  assert.deepStrictEqual(event.rawHeaders, ['content-type', 'text/plain'])

  const body = Buffer.alloc(12 + 10)
  body.writeBigUInt64LE(7n, 0)
  body.writeUInt32LE(10, 8)
  Buffer.from('0123456789').copy(body, 12)
  const bodies = new BodyParser()
  const bodyRead = Buffer.from(body.subarray(0, 15))
  assert.deepStrictEqual(bodies.parse(bodyRead), [])
  bodyRead.fill(0xff)
  const [chunk] = bodies.parse(Buffer.from(body.subarray(15)))
  assert.strictEqual(chunk.requestId, 7)
  assert.strictEqual(chunk.data.toString(), '0123456789')
})
