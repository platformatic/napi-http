// EXPERIMENT: createServer-compatible server on tokio's LocalEventLoop.
// Reuses batched.js's Request/Response classes unchanged; only the
// transport differs. Rust calls _onRequest/_onData/_onEnd synchronously from
// inside drive() on this thread, and responses go back through
// native.localRespond. Limitation: res.write() chunks are buffered until
// end(), so responses are not streamed.
const { EventEmitter } = require('events')
const native = require('./index.js')
const { Request, Response } = require('./batched.js')

// Native listen options: node:https-style key/cert (PEM strings or
// Buffers) serve HTTPS; keepAliveTimeout defaults to node:http's 5 seconds
function listenOptions(options, keepAliveTimeout = 5000) {
  return {
    key: options.key != null ? String(options.key) : undefined,
    cert: options.cert != null ? String(options.cert) : undefined,
    keepAliveTimeout,
  }
}

class LocalServer extends EventEmitter {
  constructor(handler, options = {}) {
    super()
    this._handler = handler
    this._listenOptions = listenOptions(options, options.keepAliveTimeout)
    this._requests = new Map() // id -> Request, only while a body is streaming
    this._heads = new Map() // id -> { status, headers, chunks }
    this._address = null
  }

  listen(port = 0, host = '127.0.0.1') {
    const {
      id,
      port: bound,
      address,
      family,
    } = native.localListen(
      this._onRequest.bind(this),
      this._onData.bind(this),
      this._onEnd.bind(this),
      port,
      host,
      this._listenOptions,
    )
    this._localId = id
    this._address = { address, family, port: bound }
    return Promise.resolve()
  }

  address() {
    return this._address
  }

  close() {
    if (this._localId !== undefined) {
      native.localClose(this._localId)
      this._localId = undefined
    }
    return Promise.resolve()
  }

  _onRequest(id, method, url, rawHeaders, hasBody) {
    const req = new Request(id, method, url, rawHeaders)
    const res = new Response(id, this)
    if (hasBody) this._requests.set(id, req)

    try {
      this.emit('request', req, res)
      const ret = this._handler(req, res)
      if (ret && typeof ret.catch === 'function') {
        ret.catch((err) => this._fail(res, err))
      }
    } catch (err) {
      this._fail(res, err)
    }

    // Bodyless requests end synchronously after the handler, as in batched.js
    if (!hasBody) {
      req._ended = true
      req.emit('end')
    }
  }

  _onData(id, chunk) {
    const req = this._requests.get(id)
    if (req) req.emit('data', chunk)
  }

  // `complete` is false for a body that did not come to its end (the
  // client left, or sent what is no body): the request is aborted
  _onEnd(id, complete) {
    const req = this._requests.get(id)
    if (req) {
      this._requests.delete(id)
      if (complete === false) {
        req.emit('aborted')
        req.emit('close')
        return
      }
      req._ended = true
      req.emit('end')
    }
  }

  _fail(res, err) {
    console.error('Handler error:', err)
    if (res._ended) return
    if (!res._headersSent) {
      res.statusCode = 500
      res.setHeader('content-type', 'text/plain')
      res.end('Internal Server Error')
    } else {
      res.end()
    }
  }

  // Response sink: the methods batched.js's Response calls

  // A whole response, from res.end() when nothing of it was sent: the
  // headers are the Response's flat [name, value...] list already
  _queueResponse(id, statusCode, headers, data) {
    native.localRespond(id, statusCode, headers, data === null || data.length === 0 ? undefined : data)
  }

  _queueHeadersEvent(id, statusCode, headers) {
    this._heads.set(id, { statusCode, headers, chunks: null })
  }

  _queueDataEvent(id, data) {
    const head = this._heads.get(id)
    if (head.chunks === null) head.chunks = [data]
    else head.chunks.push(data)
  }

  // The chunks are kept until end(): there is nothing for write() to
  // wait for, and it returns true
  _wrote() {
    return true
  }

  _queueEndEvent(id) {
    const head = this._heads.get(id)
    this._heads.delete(id)
    const chunks = head.chunks
    const body = chunks === null ? undefined : chunks.length === 1 ? chunks[0] : Buffer.concat(chunks)
    // The headers are the Response's flat [name, value...] list already
    native.localRespond(id, head.statusCode, head.headers, body)
  }
}

function createLocalServer(handler, options) {
  return new LocalServer(handler, options)
}

module.exports = { createLocalServer, LocalServer, listenOptions }
