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
const native = require('./lib/index.js')

// The most a server may take to start its response, and to send more of
// a body that is being read or take more of one that is being sent,
// unless connect() or request() say otherwise (0: no limit)
const DEFAULT_HEADERS_TIMEOUT = 30_000
const DEFAULT_BODY_TIMEOUT = 30_000

// The most of a body that bytes(), text() and json() hold, unless
// connect() or request() give a maxResponseSize (which can be 0: no
// limit). A body that is read as a stream has no limit without one: its
// reader says how much of it is held.
const DEFAULT_MAX_WHOLE_SIZE = 64 * 1024 * 1024

// A request body that is given whole goes with the head of its request in
// one call up to this size, which a server always lets a client send. A
// larger one may have to wait for the server to read it, so it is sent as
// a stream of one chunk: the response can come before its end, and the
// time it takes is not the server's.
const SENT_WITH_HEAD_MAX = 64 * 1024

// What a timer of Node.js counts up to: it takes more for 1 ms
const TIMER_MAX = 2 ** 31 - 1

function after(ms, callback) {
  return setTimeout(callback, Math.min(ms, TIMER_MAX))
}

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

function tooLargeWhole(most) {
  return new Error(
    `Response body larger than ${most} bytes, the most that is read whole without a maxResponseSize: ` +
      'read it as a stream, or set the option',
  )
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
//
// `maxWholeSize` is the most that bytes(), text() and json() hold of a
// body that has no maxResponseSize (0: no limit).
class Http3Body extends Readable {
  constructor(exchange, first, bodyTimeout, maxResponseSize, maxWholeSize) {
    super()
    this._exchange = exchange
    this._first = first
    this._bodyTimeout = bodyTimeout
    this._maxResponseSize = maxResponseSize
    this._maxWholeSize = maxWholeSize
    this._received = first.length
    this._taken = false
    this._timer = null
    this._onChunk = null
    this._onFailure = null
    this._onTimeout = null
    // What sends the request body, while it may still be sending
    this._upload = null
    this._failure = null
  }

  // The request body failed, or the server stopped taking it, after the
  // response was handed over. The exchange is over, but the body is not
  // destroyed from here: it may have no listener yet, or never, and an
  // 'error' nobody listens to ends the process. The failure is for the
  // read in flight, or the next one. Nothing fails a body that is whole.
  _fail(error) {
    if (this._exchange === null || this.destroyed) return
    this._failure ??= error
    this._exchange.cancel()
  }

  _read() {
    if (this._failure !== null) return void this.destroy(this._failure)
    const first = this._first
    if (first !== null) {
      this._first = null
      if (this._maxResponseSize > 0 && first.length > this._maxResponseSize) {
        return void this.destroy(tooLarge(this._maxResponseSize))
      }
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
        this.destroy(this._failure ?? error)
      }
      this._onTimeout = () => {
        this.destroy(new Error(`Response body timed out after ${this._bodyTimeout} ms (bodyTimeout)`))
      }
    }
    if (this._bodyTimeout > 0) this._timer = after(this._bodyTimeout, this._onTimeout)
    this._exchange.read().then(this._onChunk, this._onFailure)
  }

  // Also at the end of the body: a request body that is still being sent
  // is given up with its response, and its source is closed
  _destroy(error, callback) {
    clearTimeout(this._timer)
    if (this._exchange !== null) this._exchange.cancel()
    if (this._upload !== null) this._upload.stop()
    callback(error)
  }

  // The whole body, which is then in memory: up to maxResponseSize, and
  // to 64 MiB without one. A body can be read once.
  bytes() {
    // It is all here, and nobody has started to read it as a stream:
    // what is left is a stream that has ended
    if (this._exchange === null && this._first !== null && !this.destroyed) {
      const whole = this._first
      this._first = null
      this._taken = true
      if (this._maxResponseSize > 0 && whole.length > this._maxResponseSize) {
        return Promise.reject(tooLarge(this._maxResponseSize))
      }
      return Promise.resolve(whole)
    }
    if (this._taken || this.destroyed || this.readableDidRead) {
      return Promise.reject(this.errored ?? new TypeError('The body was read already, or destroyed'))
    }
    return new Promise((resolve, reject) => {
      const chunks = []
      const most = this._maxWholeSize
      let size = 0
      this.on('data', (chunk) => {
        size += chunk.length
        if (most > 0 && size > most) this.destroy(tooLargeWhole(most))
        else chunks.push(chunk)
      })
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

// Closes a source that nothing more is asked of: one that was not started
// (`iterator` is then the source, when it is one), or one that may be
// waiting for its next chunk. A Readable is destroyed: its iterator would
// return only once that chunk came.
function closeSource(source, iterator = source) {
  try {
    if (typeof source.destroy === 'function') source.destroy()
    else if (typeof iterator.return === 'function') Promise.resolve(iterator.return()).catch(noop)
  } catch {}
}

// Sends what `source` gives as the body of `exchange`, one chunk when the
// one before was taken. A source that fails is reported with `fail`, and
// so is a server that takes nothing for `bodyTimeout` ms (the addon counts
// them, for each 64 KiB of a chunk); a chunk that cannot be sent is not,
// since the response says why (the server answered without reading, or
// the exchange is over).
//
// → { done, stop }: `done` resolves when nothing more is sent, and
// `stop()` closes the source when the exchange is over before the body.
function upload(source, exchange, bodyTimeout, fail) {
  const iterator = source[Symbol.asyncIterator]()
  let over = false
  const stop = () => {
    if (over) return
    over = true
    closeSource(source, iterator)
  }
  // In 32 bits of milliseconds: 49 days
  const timeout = Math.min(bodyTimeout, 0xffffffff)
  const send = async () => {
    for (;;) {
      let chunk
      try {
        const step = await iterator.next()
        if (over) return
        if (step.done) break
        chunk = bytesOf(step.value)
      } catch (error) {
        // A source that was closed from here may say so: nothing to report.
        // The source of a chunk that is no bytes is still open.
        if (!over) {
          stop()
          fail(error)
        }
        return
      }
      let taken
      try {
        taken = await exchange.write(chunk, timeout)
      } catch {
        return void stop()
      }
      if (!taken) {
        stop()
        return void fail(new Error(`Request body timed out after ${bodyTimeout} ms (bodyTimeout)`))
      }
    }
    over = true
    await exchange.end().catch(noop)
  }
  return { done: send(), stop }
}

// The response of `head` ({ status, headers, body }), whose body goes on
// with `exchange` unless it is null. `maxResponseSize` is undefined when
// nobody gave one.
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
    // What the server says it will send is enough to refuse it. What came
    // with the head is not: how much of a body that is depends on the
    // moment, so those bytes fail the body like the ones that come later.
    const announced = method === 'HEAD' ? 0 : Number(parsed['content-length'])
    if (announced > maxResponseSize) {
      if (exchange !== null) exchange.cancel()
      throw tooLarge(maxResponseSize)
    }
  }
  const body =
    maxResponseSize === undefined
      ? new Http3Body(exchange, first, bodyTimeout, 0, DEFAULT_MAX_WHOLE_SIZE)
      : new Http3Body(exchange, first, bodyTimeout, maxResponseSize, 0)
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
  // head does not come `headersTimeout` ms after the request was sent, when
  // the server takes none of the request body for `bodyTimeout` ms, or when
  // the response announces more than `maxResponseSize` bytes. A body that
  // is a stream is closed when its request fails, whatever the reason.
  async request({ method = 'GET', path = '/', headers = {}, body, headersTimeout, bodyTimeout, maxResponseSize } = {}) {
    let source = null
    if (body !== undefined && body !== null && !Buffer.isBuffer(body)) {
      if (typeof body === 'object' && typeof body[Symbol.asyncIterator] === 'function') {
        source = body
        body = undefined
      } else {
        body = Buffer.from(body)
      }
    }
    const pairs = []
    try {
      // The request goes to `https://<the server><path>`: anything else
      // at the start of a path would be taken for a part of the server
      if (typeof path !== 'string' || path[0] !== '/') {
        throw new TypeError(`path must be a string that starts with '/', got ${inspect(path)}`)
      }
      headersTimeout = limit('headersTimeout', headersTimeout, this._headersTimeout)
      bodyTimeout = limit('bodyTimeout', bodyTimeout, this._bodyTimeout)
      maxResponseSize = limit('maxResponseSize', maxResponseSize, this._maxResponseSize)
      for (const [name, value] of Object.entries(headers)) {
        for (const one of Array.isArray(value) ? value : [value]) pairs.push(name.toLowerCase(), String(one))
      }
    } catch (error) {
      if (source !== null) closeSource(source)
      throw error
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
    let exchange = null
    let sending = null
    let failure = null
    let body = null
    let settled = false
    let timer = null
    // The exchange is over for a reason that is not its own. A response
    // that was handed over hears of it when its body is read.
    const fail = (error) => {
      failure ??= error
      if (body !== null) body._fail(error)
      exchange.cancel()
      if (sending !== null) sending.stop()
    }
    // Counts the time the server takes to answer: not the time the
    // request body takes to be sent, which has its own limit (upload())
    const wait = () => {
      if (headersTimeout === 0 || settled) return
      timer = after(headersTimeout, () => {
        fail(new Error(`Response timed out after ${headersTimeout} ms (headersTimeout)`))
      })
    }

    try {
      exchange = this._session.exchange()
      wait()
      await exchange.open(method, path, pairs)
      clearTimeout(timer)
      sending = upload(source, exchange, bodyTimeout, fail)
      sending.done.then(wait, fail)
      const head = await exchange.response()
      if (failure !== null) throw failure
      const response = respond(method, head, head.ended ? null : exchange, bodyTimeout, maxResponseSize)
      body = response.body
      if (head.ended) {
        // The server has answered whole a request it did not read whole
        exchange.cancel()
        sending.stop()
      } else {
        body._upload = sending
      }
      return response
    } catch (error) {
      // Stops the request body, when it is still being sent, and closes
      // its source, also when nothing was asked of it yet
      if (exchange !== null) exchange.cancel()
      if (sending !== null) sending.stop()
      else closeSource(source)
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
// maxResponseSize } → a session. `ca` (PEM, a string or a Buffer, or
// an array of them) replaces the root certificates of Node.js.
// `headersTimeout`, `bodyTimeout` and `maxResponseSize` are the limits of
// the session's requests (0: none). Without a `maxResponseSize` a body
// has no limit as a stream, and the one of 64 MiB when it is read whole.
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
  maxResponseSize = limit('maxResponseSize', maxResponseSize, undefined)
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
