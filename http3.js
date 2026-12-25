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
// Each response is read whole before its promise resolves.

const tls = require('node:tls')
const native = require('./index.js')

class Http3Session {
  constructor(session) {
    this._session = session
    this._closing = null
  }

  // { method = 'GET', path = '/', headers = {}, body } → { status, headers,
  // rawHeaders, body }. `headers` are lower-cased; a header sent more than
  // once is joined with ', ', but for set-cookie, which is an array.
  async request({ method = 'GET', path = '/', headers = {}, body } = {}) {
    const pairs = []
    for (const [name, value] of Object.entries(headers)) {
      for (const one of Array.isArray(value) ? value : [value]) pairs.push(name.toLowerCase(), String(one))
    }
    if (body !== undefined && body !== null && !Buffer.isBuffer(body)) body = Buffer.from(body)
    const response = await this._session.request(method, path, pairs, body ?? undefined)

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
// timeout = 10000 } → a session. `ca` (PEM, a string or a Buffer, or an
// array of them) replaces the root certificates of Node.js.
async function connect({ host = 'localhost', port = 443, servername, ca, rejectUnauthorized, timeout } = {}) {
  const roots = ca === undefined ? tls.rootCertificates : Array.isArray(ca) ? ca : [ca]
  const session = await native.http3Connect({
    host,
    port,
    servername,
    ca: rejectUnauthorized === false ? undefined : roots.map(String).join('\n'),
    rejectUnauthorized,
    timeout,
  })
  return new Http3Session(session)
}

module.exports = { connect, Http3Session }
