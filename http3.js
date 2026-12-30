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
// Each response is read whole before its promise resolves, so a request
// has a time limit and a response body a size limit: the server is who
// says how long and how much.

const tls = require('node:tls')
const { inspect } = require('node:util')
const native = require('./index.js')

// The most a request may take, and the most bytes of a response body,
// unless connect() or request() say otherwise (0: no limit)
const DEFAULT_REQUEST_TIMEOUT = 30_000
const DEFAULT_MAX_RESPONSE_SIZE = 64 * 1024 * 1024

// A limit as it was given, or `fallback` without one
function limit(name, value, fallback) {
  if (value === undefined) return fallback
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`${name} must be an integer that is not negative, got ${inspect(value)}`)
  }
  return value
}

class Http3Session {
  constructor(session, requestTimeout, maxResponseSize) {
    this._session = session
    this._closing = null
    this._requestTimeout = requestTimeout
    this._maxResponseSize = maxResponseSize
  }

  // { method = 'GET', path = '/', headers = {}, body, timeout,
  // maxResponseSize } → { status, headers, rawHeaders, body }. `headers`
  // are lower-cased; a header sent more than once is joined with ', ', but
  // for set-cookie, which is an array. `timeout` (milliseconds for the
  // whole exchange) and `maxResponseSize` (bytes of the response body)
  // are the session's unless given; the request fails over either.
  async request({ method = 'GET', path = '/', headers = {}, body, timeout, maxResponseSize } = {}) {
    timeout = limit('timeout', timeout, this._requestTimeout)
    maxResponseSize = limit('maxResponseSize', maxResponseSize, this._maxResponseSize)
    const pairs = []
    for (const [name, value] of Object.entries(headers)) {
      for (const one of Array.isArray(value) ? value : [value]) pairs.push(name.toLowerCase(), String(one))
    }
    if (body !== undefined && body !== null && !Buffer.isBuffer(body)) body = Buffer.from(body)
    const response = await this._session.request(
      method,
      path,
      pairs,
      body ?? undefined,
      // The native side counts milliseconds in 32 bits: 49 days
      Math.min(timeout, 0xffffffff),
      maxResponseSize,
    )

    const raw = response.headers
    const parsed = {}
    for (let i = 0; i < raw.length; i += 2) {
      const name = raw[i]
      const value = raw[i + 1]
      if (name === 'set-cookie') (parsed[name] ??= []).push(value)
      else parsed[name] = parsed[name] === undefined ? value : `${parsed[name]}, ${value}`
    }
    return { status: response.status, headers: parsed, rawHeaders: raw, body: response.body }
  }

  // Closes the connection. Requests in flight fail.
  close() {
    this._closing ??= this._session.close()
    return this._closing
  }
}

// { host, port, servername = host, ca, rejectUnauthorized = true,
// timeout = 10000, requestTimeout = 30000, maxResponseSize = 64 MiB } → a
// session. `ca` (PEM, a string or a Buffer, or an array of them) replaces
// the root certificates of Node.js. `requestTimeout` and `maxResponseSize`
// are the limits of the session's requests (0: none).
async function connect({
  host = 'localhost',
  port = 443,
  servername,
  ca,
  rejectUnauthorized,
  timeout,
  requestTimeout,
  maxResponseSize,
} = {}) {
  requestTimeout = limit('requestTimeout', requestTimeout, DEFAULT_REQUEST_TIMEOUT)
  maxResponseSize = limit('maxResponseSize', maxResponseSize, DEFAULT_MAX_RESPONSE_SIZE)
  const roots = ca === undefined ? tls.rootCertificates : Array.isArray(ca) ? ca : [ca]
  const session = await native.http3Connect({
    host,
    port,
    servername,
    ca: rejectUnauthorized === false ? undefined : roots.map(String).join('\n'),
    rejectUnauthorized,
    timeout,
  })
  return new Http3Session(session, requestTimeout, maxResponseSize)
}

module.exports = { connect, Http3Session }
