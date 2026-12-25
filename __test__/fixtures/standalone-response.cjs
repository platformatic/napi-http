'use strict'

// Responses built by hand on http.ServerResponse, the way light-my-request
// (Fastify's inject()) and other test tools build them: no server, a mock
// socket. Prints what each one wrote to its socket and emitted. The spec
// runs this on plain Node.js and under the compat preload, and compares.

const http = require('node:http')
const util = require('node:util')
const { Readable, Writable } = require('node:stream')

function request(method = 'GET', minor = 1) {
  const req = new Readable({ read() {} })
  return Object.assign(req, {
    method,
    url: '/',
    headers: {},
    httpVersion: `1.${minor}`,
    httpVersionMajor: 1,
    httpVersionMinor: minor,
  })
}

function collector(written) {
  return new Writable({
    write(chunk, encoding, callback) {
      written.push(chunk.toString('latin1'))
      callback()
    },
  })
}

// A subclass in the style of light-my-request's Response
function Response(req) {
  http.ServerResponse.call(this, req)
  this.custom = true
}
util.inherits(Response, http.ServerResponse)
Response.prototype.writeHead = function () {
  this.wroteHead = (this.wroteHead ?? 0) + 1
  return http.ServerResponse.prototype.writeHead.apply(this, arguments)
}

const cases = {
  'end(string)': (res) => {
    res.setHeader('Content-Type', 'text/plain')
    res.end('hello')
  },
  'writeHead, two writes, end': (res) => {
    res.writeHead(201, { 'X-A': 'b' })
    res.write('one')
    res.write(Buffer.from('two'))
    res.end()
  },
  'end(buffer) with a callback': (res, note) => {
    res.end(Buffer.from('bytes'), () => note('end callback'))
  },
  'explicit content-length': (res) => {
    res.setHeader('Content-Length', 5)
    res.write('he')
    res.end('llo')
  },
  'no content': (res) => {
    res.statusCode = 204
    res.end()
  },
  trailers: (res) => {
    res.setHeader('Trailer', 'X-Checksum')
    res.write('body')
    res.addTrailers({ 'X-Checksum': 'abc' })
    res.end()
  },
  'connection close': (res) => {
    res.setHeader('Connection', 'close')
    res.end('bye')
  },
  'no date': (res) => {
    res.sendDate = false
    res.end('x')
  },
  'head request': (res) => res.end('ignored'),
  'http/1.0 request': (res) => res.end('old'),
  'writeHead twice throws': (res, note) => {
    res.writeHead(200)
    try {
      res.writeHead(200)
    } catch (err) {
      note(`threw ${err.code}`)
    }
    res.end()
  },
  'a subclass': (res, note) => {
    res.end('sub')
    note(`custom: ${res.custom}, writeHead calls: ${res.wroteHead}, instanceof: ${res instanceof http.ServerResponse}`)
  },
  destroy: (res) => {
    res.write('partial')
    res.destroy(new Error('boom'))
  },
}

async function run(name, respond) {
  const written = []
  const events = []
  const note = (event) => events.push(event)
  const req = request(name === 'head request' ? 'HEAD' : 'GET', name === 'http/1.0 request' ? 0 : 1)
  const res = name === 'a subclass' ? new Response(req) : new http.ServerResponse(req)
  const socket = collector(written)
  socket.on('error', (err) => note(`socket error ${err.message}`))
  socket.on('close', () => note('socket close'))
  res.on('finish', () => note('finish'))
  res.on('close', () => note('close'))
  res.on('error', (err) => note(`error ${err.message}`))
  res.assignSocket(socket)
  respond(res, note)
  await new Promise((resolve) => setTimeout(resolve, 20))
  return {
    wire: written.join('').replace(/Date: [^\r]+/, 'Date: <date>'),
    header: String(res._header).replace(/Date: [^\r]+/, 'Date: <date>'),
    events,
    state: {
      headersSent: res.headersSent,
      writableEnded: res.writableEnded,
      writableFinished: res.writableFinished,
      finished: res.finished,
      destroyed: res.destroyed,
      statusCode: res.statusCode,
      statusMessage: res.statusMessage,
      headers: res.getHeaders(),
    },
  }
}

async function injected() {
  const inject = require('light-my-request')
  const response = await inject(
    (req, res) => {
      res.setHeader('Content-Type', 'application/json')
      res.setHeader('Set-Cookie', ['a=1', 'b=2'])
      res.end(JSON.stringify({ url: req.url, method: req.method }))
    },
    { method: 'POST', url: '/injected?x=1', payload: { a: 1 } },
  )
  const { date, ...headers } = response.headers
  return { statusCode: response.statusCode, headers, hasDate: typeof date === 'string', payload: response.payload }
}

;(async () => {
  const results = {}
  for (const [name, respond] of Object.entries(cases)) results[name] = await run(name, respond)
  results['light-my-request'] = await injected()
  // A compat server still serves (the classes are shared with it)
  results.server = await new Promise((resolve) => {
    const server = http.createServer((req, res) => res.end(`served ${req.url}`))
    server.listen(0, '127.0.0.1', async () => {
      const response = await fetch(`http://127.0.0.1:${server.address().port}/x`)
      const text = await response.text()
      server.close()
      server.closeAllConnections?.()
      resolve(text)
    })
  })
  process.stdout.write(JSON.stringify(results, null, 2))
  process.exit(0)
})()
