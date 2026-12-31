'use strict'

// A small HTTP/3 client. Node.js has none: the tests of the HTTP/3 server
// (createServer(handler, { key, cert, http3: true })) use this one, and so
// can a health check.
//
//   const { connect } = require('napi-http/http3.js')
//   const session = await connect({ host: 'localhost', port: 3000 })
//   const { status, headers, body } = await session.request({ path: '/' })
//   await session.close()
//
// A session is one QUIC connection; its requests run at the same time.
// A response is there as soon as its head is, and its body is a stream:
// read it (for await, 'data', body.text(), body.json(), body.bytes()) or
// destroy it. What is not read stays with the server, which is stopped by
// the flow control of QUIC, so a body takes the memory its reader lets it.
// A request body can be a stream too (a Readable, an async generator).

const tls = require('node:tls')
const { inspect } = require('node:util')
const { Readable } = require('node:stream')
const native = require('./index.js')

// The most a server may take to start its response, and to send more of
// a body that is being read, unless connect() or request() say otherwise
// (0: no limit)
const DEFAULT_HEADERS_TIMEOUT = 30_000
const DEFAULT_BODY_TIMEOUT = 30_000

// A request body that is given whole goes with the head of its request in
// one call up to this size, which a server always lets a client send. A
// larger one may have to wait for the server to read it, so it is sent as
// a stream of one chunk: the response can come before its end, and the
// time it takes is not the server's.
const SENT_WITH_HEAD_MAX = 64 * 1024

async function* once(chunk) {
  yield chunk
}

// A limit as it was given, or `fallback` without one
function limit(name, value, fallback) {
  if (value === undefined) return fallback
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`${name} must be an integer that is not negative, got ${inspect(value)}`)
  }
  return value
}

function tooLarge(maxResponseSize) {
  return new Error(`Response body larger than maxResponseSize (${maxResponseSize} bytes)`)
}

function noop() {}

const EMPTY = Buffer.alloc(0)

// The body of a response. Nothing is asked of the server between two
// reads; a read that gets nothing for `bodyTimeout` ms, or bytes over
// `maxResponseSize`, fails the stream.
//
// `first` is what of the body came with the head, and `exchange` is null
// when that is all of it: a small response, which is most of them, is
// whole when its request resolves. It then costs no call into the addon,
// and bytes() no turn of the stream.
class Http3Body extends Readable {
  constructor(exchange, first, bodyTimeout, maxResponseSize) {
    super()
    this._exchange = exchange
    this._first = first
    this._bodyTimeout = bodyTimeout
    this._maxResponseSize = maxResponseSize
    this._received = first.length
    this._taken = false
    this._timer = null
    this._onChunk = null
    this._onFailure = null
    this._onTimeout = null
  }

  _read() {
    const first = this._first
    if (first !== null) {
      this._first = null
      if (this._exchange === null) {
        if (first.length > 0) this.push(first)
        this.push(null)
        return
      }
      // An empty chunk would not be taken as progress
      if (first.length > 0) return void this.push(first)
    } else if (this._exchange === null) {
      return void this.push(null)
    }

    if (this._onChunk === null) {
      this._onChunk = (chunk) => {
        clearTimeout(this._timer)
        if (this.destroyed) return
        if (chunk === null) return void this.push(null)
        this._received += chunk.length
        if (this._maxResponseSize > 0 && this._received > this._maxResponseSize) {
          this.destroy(tooLarge(this._maxResponseSize))
        } else {
          this.push(chunk)
        }
      }
      this._onFailure = (error) => {
        clearTimeout(this._timer)
        this.destroy(error)
      }
      this._onTimeout = () => {
        this.destroy(new Error(`Response body timed out after ${this._bodyTimeout} ms (bodyTimeout)`))
      }
    }
    if (this._bodyTimeout > 0) this._timer = setTimeout(this._onTimeout, this._bodyTimeout)
    this._exchange.read().then(this._onChunk, this._onFailure)
  }

  // Also at the end of the body: a request body that is still being sent
  // is given up with its response
  _destroy(error, callback) {
    clearTimeout(this._timer)
    if (this._exchange !== null) this._exchange.cancel()
    callback(error)
  }

  // The whole body, which is then in memory: for a server that is not
  // trusted, with a maxResponseSize. A body can be read once.
  bytes() {
    // It is all here, and nobody has started to read it as a stream:
    // what is left is a stream that has ended
    if (this._exchange === null && this._first !== null && !this.destroyed) {
      const whole = this._first
      this._first = null
      this._taken = true
      return Promise.resolve(whole)
    }
    if (this._taken || this.destroyed || this.readableDidRead) {
      return Promise.reject(this.errored ?? new TypeError('The body was read already, or destroyed'))
    }
    return new Promise((resolve, reject) => {
      const chunks = []
      this.on('data', (chunk) => chunks.push(chunk))
      this.once('end', () => resolve(chunks.length === 1 ? chunks[0] : Buffer.concat(chunks)))
      this.once('error', reject)
      // Destroyed by someone else, without an error
      this.once('close', () => reject(new Error('The body was destroyed before its end')))
    })
  }

  // As UTF-8, without a byte order mark
  async text() {
    const bytes = await this.bytes()
    const start = bytes.length >= 3 && bytes[0] === 0xef && bytes[1] === 0xbb && bytes[2] === 0xbf ? 3 : 0
    return bytes.toString('utf8', start)
  }

  async json() {
    return JSON.parse(await this.text())
  }
}

// A chunk of a request body, as the bytes to send
function bytesOf(chunk) {
  if (typeof chunk === 'string') return Buffer.from(chunk)
  if (Buffer.isBuffer(chunk)) return chunk
  if (ArrayBuffer.isView(chunk)) return Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
  throw new TypeError(`A chunk of a request body must be a string or bytes, got ${inspect(chunk)}`)
}

// Sends what `source` gives as the body of `exchange`, one chunk when the
// one before was taken. A source that fails is reported with `fail`; a
// chunk that cannot be sent is not, since the response says why (the
// server answered without reading, or the exchange is over).
async function upload(source, exchange, fail) {
  const iterator = source[Symbol.asyncIterator]()
  for (;;) {
    let chunk
    try {
      const step = await iterator.next()
      if (step.done) break
      chunk = bytesOf(step.value)
    } catch (error) {
      fail(error)
      // The source of a chunk that is no bytes is still open
      if (iterator.return) Promise.resolve(iterator.return()).catch(noop)
      return
    }
    try {
      await exchange.write(chunk)
    } catch {
      if (iterator.return) await Promise.resolve(iterator.return()).catch(noop)
      return
    }
  }
  await exchange.end().catch(noop)
}

// The response of `head` ({ status, headers, body }), whose body goes on
// with `exchange` unless it is null
function respond(method, head, exchange, bodyTimeout, maxResponseSize) {
  const raw = head.headers
  const parsed = {}
  for (let i = 0; i < raw.length; i += 2) {
    const name = raw[i]
    const value = raw[i + 1]
    if (name === 'set-cookie') (parsed[name] ??= []).push(value)
    else parsed[name] = parsed[name] === undefined ? value : `${parsed[name]}, ${value}`
  }
  const first = head.body ?? EMPTY
  if (maxResponseSize > 0) {
    // What the server says it will send is enough to refuse it
    const announced = method === 'HEAD' ? 0 : Number(parsed['content-length'])
    if (announced > maxResponseSize || first.length > maxResponseSize) {
      if (exchange !== null) exchange.cancel()
      throw tooLarge(maxResponseSize)
    }
  }
  const body = new Http3Body(exchange, first, bodyTimeout, maxResponseSize)
  return { status: head.status, headers: parsed, rawHeaders: raw, body }
}

class Http3Session {
  constructor(session, headersTimeout, bodyTimeout, maxResponseSize) {
    this._session = session
    this._closing = null
    this._headersTimeout = headersTimeout
    this._bodyTimeout = bodyTimeout
    this._maxResponseSize = maxResponseSize
  }

  // { method = 'GET', path = '/', headers = {}, body, headersTimeout,
  // bodyTimeout, maxResponseSize } → { status, headers, rawHeaders, body },
  // as soon as the head of the response is there. `headers` are
  // lower-cased; a header sent more than once is joined with ', ', but for
  // set-cookie, which is an array. The request body is a string, bytes, or
  // an async iterable of them; the response body is a stream (Http3Body).
  // The limits are the session's unless given: the request fails when the
  // head does not come `headersTimeout` ms after the request was sent, or
  // announces more than `maxResponseSize` bytes.
  async request({ method = 'GET', path = '/', headers = {}, body, headersTimeout, bodyTimeout, maxResponseSize } = {}) {
    headersTimeout = limit('headersTimeout', headersTimeout, this._headersTimeout)
    bodyTimeout = limit('bodyTimeout', bodyTimeout, this._bodyTimeout)
    maxResponseSize = limit('maxResponseSize', maxResponseSize, this._maxResponseSize)
    const pairs = []
    for (const [name, value] of Object.entries(headers)) {
      for (const one of Array.isArray(value) ? value : [value]) pairs.push(name.toLowerCase(), String(one))
    }
    let source = null
    if (body !== undefined && body !== null && !Buffer.isBuffer(body)) {
      if (typeof body === 'object' && typeof body[Symbol.asyncIterator] === 'function') {
        source = body
        body = undefined
      } else {
        body = Buffer.from(body)
      }
    }
    if (source === null && body && body.length > SENT_WITH_HEAD_MAX) {
      source = once(body)
      body = undefined
    }

    if (source !== null) {
      return this._streamed(method, path, pairs, source, headersTimeout, bodyTimeout, maxResponseSize)
    }
    // Nothing to send as a stream: one call into the addon, which counts
    // headersTimeout itself (in 32 bits of milliseconds: 49 days)
    const answer = await this._session.request(
      method,
      path,
      pairs,
      body ?? undefined,
      Math.min(headersTimeout, 0xffffffff),
    )
    return respond(method, answer, answer.exchange ?? null, bodyTimeout, maxResponseSize)
  }

  // A request whose body is a stream: it is sent while the response is
  // waited for, and either can end the other
  async _streamed(method, path, pairs, source, headersTimeout, bodyTimeout, maxResponseSize) {
    const exchange = this._session.exchange()
    let failure = null
    let body = null
    let settled = false
    let timer = null
    // The exchange is over for a reason that is not its own
    const fail = (error) => {
      failure ??= error
      exchange.cancel()
      if (body !== null) body.destroy(error)
    }
    // Counts the time the server takes to answer: not the time the
    // request body takes to be sent
    const wait = () => {
      if (headersTimeout === 0 || settled) return
      timer = setTimeout(() => {
        fail(new Error(`Response timed out after ${headersTimeout} ms (headersTimeout)`))
      }, headersTimeout)
    }

    try {
      wait()
      await exchange.open(method, path, pairs)
      clearTimeout(timer)
      upload(source, exchange, fail).then(wait, fail)
      const head = await exchange.response()
      if (failure !== null) throw failure
      const response = respond(method, head, head.ended ? null : exchange, bodyTimeout, maxResponseSize)
      body = response.body
      // The server has answered whole a request it did not read whole
      if (head.ended) exchange.cancel()
      return response
    } catch (error) {
      // Stops the request body, when it is still being sent
      exchange.cancel()
      throw failure ?? error
    } finally {
      settled = true
      clearTimeout(timer)
    }
  }

  // Closes the connection. Requests in flight fail.
  close() {
    this._closing ??= this._session.close()
    return this._closing
  }
}

// { host, port, servername = host, ca, rejectUnauthorized = true,
// timeout = 10000, headersTimeout = 30000, bodyTimeout = 30000,
// maxResponseSize = 0 } → a session. `ca` (PEM, a string or a Buffer, or
// an array of them) replaces the root certificates of Node.js.
// `headersTimeout`, `bodyTimeout` and `maxResponseSize` are the limits of
// the session's requests (0: none).
async function connect({
  host = 'localhost',
  port = 443,
  servername,
  ca,
  rejectUnauthorized,
  timeout,
  headersTimeout,
  bodyTimeout,
  maxResponseSize,
} = {}) {
  headersTimeout = limit('headersTimeout', headersTimeout, DEFAULT_HEADERS_TIMEOUT)
  bodyTimeout = limit('bodyTimeout', bodyTimeout, DEFAULT_BODY_TIMEOUT)
  maxResponseSize = limit('maxResponseSize', maxResponseSize, 0)
  const roots = ca === undefined ? tls.rootCertificates : Array.isArray(ca) ? ca : [ca]
  const session = await native.http3Connect({
    host,
    port,
    servername,
    ca: rejectUnauthorized === false ? undefined : roots.map(String).join('\n'),
    rejectUnauthorized,
    timeout,
  })
  return new Http3Session(session, headersTimeout, bodyTimeout, maxResponseSize)
}

module.exports = { connect, Http3Session, Http3Body }
