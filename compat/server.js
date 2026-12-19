// Copyright Joyent, Inc. and other Node contributors.
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the
// "Software"), to deal in the Software without restriction, including
// without limitation the rights to use, copy, modify, merge, publish,
// distribute, sublicense, and/or sell copies of the Software, and to permit
// persons to whom the Software is furnished to do so, subject to the
// following conditions:
//
// The above copyright notice and this permission notice shall be included
// in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
// MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN
// NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM,
// DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR
// OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE
// USE OR OTHER DEALINGS IN THE SOFTWARE.

'use strict'

// ServerResponse from Node.js lib/_http_server.js, a stand-in for net.Socket
// modeled on BatchedSocket (lib/internal/http/batched_server.js), and the
// glue that feeds both to the batched servers of this module.
//
// Handlers get node:http's IncomingMessage (a Readable) and ServerResponse
// (with the whole OutgoingMessage API) instead of the minimal Request and
// Response classes of batched.js. Responses still leave in the binary batch
// format: one head entry, body chunks and an end marker per response.

const EventEmitter = require('events')
const net = require('net')
const {
  STATUS_CODES,
  codes: {
    ERR_HTTP_HEADERS_SENT,
    ERR_HTTP_INVALID_STATUS_CODE,
    ERR_HTTP_SOCKET_ASSIGNED,
    ERR_HTTP_SOCKET_ENCODING,
    ERR_INVALID_ARG_VALUE,
    ERR_INVALID_CHAR,
    ERR_SERVER_ALREADY_LISTEN,
    ERR_SERVER_NOT_RUNNING,
    ERR_SOCKET_BAD_PORT,
  },
  checkInvalidHeaderChar,
} = require('./common.js')
const { Readable } = require('stream')
const { IdMap } = require('../id-map.js')
const { HeaderParser } = require('../batched.js')
const {
  IncomingMessage,
  kBatchGeneration,
  kConnectionClosed,
  kDetachAbortSignal,
  kRequestId,
  kResponse,
  kServer,
  kSocket,
  getRawHeader,
} = require('./incoming.js')
const { OutgoingMessage, kOutHeaders, kUniqueHeaders, parseUniqueHeadersOption } = require('./outgoing.js')

// Whether a stream that ends while nobody observes it schedules a tick to
// emit 'readable' all the same. Newer versions of Node.js (24.24) schedule
// none, and emit the event to a 'readable' listener added later.
const EOF_TICKS_FOR_NOBODY = (() => {
  const probe = new Readable({ read() {} })
  probe.push(null)
  return probe._readableState.emittedReadable === true
})()

const kState = Symbol('kState')
const kRequest = Symbol('kRequest')
const kRaw = Symbol('kRaw')
const kTimer = Symbol('kTimer')
const kPeer = Symbol('kPeer')

const statusLineCache = []

function ServerResponse(req, options) {
  OutgoingMessage.call(this, options)

  if (req.method === 'HEAD') this._hasBody = false

  this.req = req
  this._aborted = false
  this.sendDate = true
  this._sent100 = false
  this._expect_continue = false

  if (req.httpVersionMajor < 1 || (req.httpVersionMajor === 1 && req.httpVersionMinor < 1)) {
    this.shouldKeepAlive = false
  }
}
Object.setPrototypeOf(ServerResponse.prototype, OutgoingMessage.prototype)
Object.setPrototypeOf(ServerResponse, OutgoingMessage)

ServerResponse.prototype.statusCode = 200
ServerResponse.prototype.statusMessage = undefined

// The request's FakeSocket, created on first access
ServerResponse.prototype._lazySocket = function _lazySocket() {
  return this.req.socket
}

// Transport hooks: the response leaves through the batch queues of the
// server that received the request
// After an abort (connection reset) nothing more goes out for the response
ServerResponse.prototype._transportHead = function _transportHead() {
  if (this._aborted) return
  const req = this.req
  req[kServer]._queueHeadersEvent(req[kRequestId], this.statusCode, this._headerList, false)
}

ServerResponse.prototype._transportData = function _transportData(data) {
  if (this._aborted) return
  const req = this.req
  req[kServer]._queueDataEvent(req[kRequestId], data)
}

// The servers write a string into their batch as UTF-8 (_queuesStrings in
// batched.js): no Buffer is made of it first
ServerResponse.prototype._transportTakesString = function _transportTakesString(encoding) {
  return (
    (encoding === undefined || encoding === null || encoding === 'utf8' || encoding === 'utf-8') &&
    this.req[kServer]._queuesStrings === true
  )
}

ServerResponse.prototype._transportCallback = function _transportCallback(callback) {
  this.req[kServer]._compatDefer(callback)
}

ServerResponse.prototype._transportEnd = function _transportEnd() {
  const req = this.req
  const server = req[kServer]
  if (req[kBatchGeneration] === server._batchGeneration) server._batchOpen--
  server._inflight.delete(req[kRequestId])
  // The socket's inactivity timer ends with the response
  const socket = req[kSocket]
  if (socket !== null) socket.setTimeout(0)
  // Only after a whole body: the end of an aborted response resets it
  if (this._trailerList !== null && !this._aborted) {
    server._queueTrailersEvent(req[kRequestId], this._trailerList)
  }
  server._queueEndEvent(req[kRequestId])
}

// Like destroying the socket on node:http: an unsent response resets the
// connection (status 0 tells the transport), a started one is cut short
ServerResponse.prototype._transportAbort = function _transportAbort(error) {
  // The response does not count as ended (writableEnded), like on node:http
  // where a destroyed socket leaves it unfinished
  if (this.finished || this._aborted) return
  this._aborted = true
  const req = this.req
  const server = req[kServer]
  const id = req[kRequestId]
  if (!this._headerSent) {
    server._queueHeadersEvent(id, 0, [], false)
    this._headerSent = true
  } else {
    server._queueResetEvent(id)
  }
  this._transportEnd()
}

// Like resOnFinish() in lib/_http_server.js
ServerResponse.prototype._afterFinish = function _afterFinish() {
  const req = this.req
  req[kDetachAbortSignal]()

  // If the user never called req.read(), and didn't pipe() or
  // .resume() or .on('data'), then we call req._dump() so that the
  // bytes will be pulled off the wire.
  if (!req._consuming && !req._readableState.resumeScheduled) {
    if (req.complete && req.readableLength === 0 && !hasStreamListeners(req)) {
      // Nobody can observe its 'end' and 'close': skip the ticks the
      // Readable needs to emit them (optimizeEmptyRequests in node:http)
      req._dumpAndCloseReadable()
    } else {
      req._dump()
    }
  }

  // 'close' follows on the next tick, for all the responses finished in
  // this batch at once
  req[kServer]._compatClose(this)
}

function hasStreamListeners(req) {
  return (
    req.listenerCount('end') !== 0 ||
    req.listenerCount('close') !== 0 ||
    req.listenerCount('data') !== 0 ||
    req.listenerCount('readable') !== 0 ||
    req.listenerCount('error') !== 0
  )
}

function emitCloses(server) {
  const responses = server._compatCloses
  server._compatCloses = []
  for (let i = 0; i < responses.length; i++) {
    emitCloseNT(responses[i])
  }
}

function emitCloseNT(self) {
  if (!self._closed) {
    self.destroyed = true
    self._closed = true
    self.emit('close')
  }
}

function onServerResponseClose() {
  if (this._httpMessage) {
    emitCloseNT(this._httpMessage)
  }
}

ServerResponse.prototype.assignSocket = function assignSocket(socket) {
  if (socket._httpMessage) {
    throw new ERR_HTTP_SOCKET_ASSIGNED()
  }
  socket._httpMessage = this
  socket.on('close', onServerResponseClose)
  this.socket = socket
  this.emit('socket', socket)
  this._flush()
}

ServerResponse.prototype.detachSocket = function detachSocket(socket) {
  socket.removeListener('close', onServerResponseClose)
  socket._httpMessage = null
  this.socket = null
}

// hyper answers Expect: 100-continue by itself when the body is first
// read, and the batch format has no informational responses: these only
// validate and call back
ServerResponse.prototype.writeInformation = function writeInformation(statusCode, headers, cb) {
  if (this._header) {
    throw new ERR_HTTP_HEADERS_SENT('write')
  }
  if (typeof cb === 'function') process.nextTick(cb)
  return true
}

ServerResponse.prototype.writeContinue = function writeContinue(cb) {
  this.writeInformation(100, null, cb)
  this._sent100 = true
}

ServerResponse.prototype.writeProcessing = function writeProcessing(cb) {
  this.writeInformation(102, null, cb)
}

ServerResponse.prototype.writeEarlyHints = function writeEarlyHints(hints, cb) {
  this.writeInformation(103, hints, cb)
}

ServerResponse.prototype._implicitHeader = function _implicitHeader() {
  this.writeHead(this.statusCode)
}

ServerResponse.prototype.writeHead = writeHead
function writeHead(statusCode, reason, obj) {
  if (this._header) {
    throw new ERR_HTTP_HEADERS_SENT('write')
  }

  const originalStatusCode = statusCode

  statusCode |= 0
  if (statusCode < 100 || statusCode > 999) {
    throw new ERR_HTTP_INVALID_STATUS_CODE(originalStatusCode)
  }

  if (typeof reason === 'string') {
    // writeHead(statusCode, reasonPhrase[, headers])
    this.statusMessage = reason
  } else {
    // writeHead(statusCode[, headers])
    this.statusMessage ||= STATUS_CODES[statusCode] || 'unknown'
    obj ??= reason
  }
  this.statusCode = statusCode

  let headers
  if (this[kOutHeaders]) {
    // Slow-case: when progressive API and header fields are passed.
    let k
    if (Array.isArray(obj)) {
      if (obj.length % 2 !== 0) {
        throw new ERR_INVALID_ARG_VALUE('headers', obj)
      }

      // Headers in obj should override previous headers but still
      // allow explicit duplicates. To do so, we first remove any
      // existing conflicts, then use appendHeader.

      for (let n = 0; n < obj.length; n += 2) {
        k = obj[n + 0]
        this.removeHeader(k)
      }

      for (let n = 0; n < obj.length; n += 2) {
        k = obj[n + 0]
        if (k) this.appendHeader(k, obj[n + 1])
      }
    } else if (obj) {
      const keys = Object.keys(obj)
      // Retain for(;;) loop for performance reasons
      // Refs: https://github.com/nodejs/node/pull/30958
      for (let i = 0; i < keys.length; i++) {
        k = keys[i]
        if (k) this.setHeader(k, obj[k])
      }
    }
    // Only progressive api is used
    headers = this[kOutHeaders]
  } else {
    // Only writeHead() called
    headers = obj
  }

  // The status line is not sent (hyper renders its own, with the canonical
  // reason phrase), but _header keeps it like upstream
  let statusLine
  if (this.statusMessage === STATUS_CODES[statusCode]) {
    statusLine = statusLineCache[statusCode] ??= `HTTP/1.1 ${statusCode} ${this.statusMessage}\r\n`
  } else {
    if (checkInvalidHeaderChar(this.statusMessage)) throw new ERR_INVALID_CHAR('statusMessage')

    statusLine = `HTTP/1.1 ${statusCode} ${this.statusMessage}\r\n`
  }

  if (statusCode === 204 || statusCode === 304 || (statusCode >= 100 && statusCode <= 199)) {
    // RFC 2616, 10.2.5 / 10.3.5 / 10.1: no message body
    this._hasBody = false
  }

  // Don't keep alive connections where the client expects 100 Continue
  // but we sent a final status; they may put extra bytes on the wire.
  if (this._expect_continue && !this._sent100) {
    this.shouldKeepAlive = false
  }

  this._storeHeader(statusLine, headers)

  return this
}

// The parts of net.Socket that node:http and request handlers use, for a
// request of the batched transport (which does not expose connections).
// Modeled on BatchedSocket in lib/internal/http/batched_server.js.
// Instances pass instanceof net.Socket.
class FakeSocket extends EventEmitter {
  constructor(server, req) {
    super()
    this.server = server
    this[kRequest] = req
    this[kPeer] = undefined
    this[kRaw] = null
    this[kTimer] = null
    this[kResponse] = req[kResponse]
    this._httpMessage = req[kResponse]
    this._paused = false
    this.parser = null
    this.timeout = 0
    this.allowHalfOpen = true
    // net.Socket defines these as accessors
    const open = !req[kConnectionClosed]
    this[kState] = { destroyed: !open, readable: open, writable: open, bytesRead: 0, bytesWritten: 0 }
    this._writableState = { corked: 0, errored: null, needDrain: false, highWaterMark: 16 * 1024 }
    if (server._compatSecure) {
      this.encrypted = true
      this.servername = undefined
    }
  }

  get _handle() {
    return null
  }
  set _handle(value) {}

  get destroyed() {
    return this[kState].destroyed
  }
  set destroyed(value) {
    this[kState].destroyed = value
  }

  get readable() {
    return this[kState].readable
  }
  set readable(value) {
    this[kState].readable = value
  }

  get writable() {
    return this[kState].writable
  }
  set writable(value) {
    this[kState].writable = value
  }

  get bytesRead() {
    return this[kState].bytesRead
  }
  set bytesRead(value) {
    this[kState].bytesRead = value
  }

  get bytesWritten() {
    return this[kState].bytesWritten
  }
  set bytesWritten(value) {
    this[kState].bytesWritten = value
  }

  get closed() {
    return this.destroyed
  }

  get writableEnded() {
    return !this.writable
  }
  get writableFinished() {
    return !this.writable
  }
  get readableEnded() {
    return !this.readable
  }
  get readableFlowing() {
    return true
  }
  get readableLength() {
    return 0
  }
  get writableLength() {
    return 0
  }
  get bufferSize() {
    return 0
  }
  get errored() {
    return null
  }
  get readableHighWaterMark() {
    return 16 * 1024
  }
  get writableHighWaterMark() {
    return this._writableState.highWaterMark
  }
  get writableNeedDrain() {
    return false
  }
  get writableCorked() {
    return this._writableState.corked
  }
  get pending() {
    return false
  }
  get connecting() {
    return false
  }
  get _connecting() {
    return false
  }
  get readyState() {
    if (this.destroyed) return 'closed'
    return this.writable ? 'open' : 'readOnly'
  }

  // The transport does not report peers yet
  // The client address, asked to the transport on first use
  #peer() {
    if (this[kPeer] === undefined) {
      this[kPeer] = this.server._compatPeer(this[kRequest][kRequestId]) ?? null
    }
    return this[kPeer]
  }

  get remoteAddress() {
    return this.#peer()?.address
  }
  get remotePort() {
    return this.#peer()?.port
  }
  get remoteFamily() {
    return this.#peer()?.family
  }
  get localAddress() {
    return this.server.address()?.address
  }
  get localPort() {
    return this.server.address()?.port
  }
  get localFamily() {
    return this.server.address()?.family
  }

  address() {
    return this.server.address() ?? {}
  }

  // Plain EventEmitter listeners: there is no readable state to update.
  on(event, listener) {
    return EventEmitter.prototype.on.call(this, event, listener)
  }

  addListener(event, listener) {
    return this.on(event, listener)
  }

  prependListener(event, listener) {
    return EventEmitter.prototype.prependListener.call(this, event, listener)
  }

  removeListener(event, listener) {
    return EventEmitter.prototype.removeListener.call(this, event, listener)
  }

  off(event, listener) {
    return this.removeListener(event, listener)
  }

  // Like node:http, which owns the data of the socket.
  setEncoding() {
    throw new ERR_HTTP_SOCKET_ENCODING()
  }

  // Bytes are framed by hyper: raw writes are not possible
  // Raw writes are a whole HTTP response (see RawResponse)
  write(data, encoding, cb) {
    if (typeof encoding === 'function') {
      cb = encoding
      encoding = undefined
    }
    const res = this[kResponse]
    if (this.destroyed || !this.writable || res === null || (res.headersSent && this[kRaw] === null)) {
      if (typeof cb === 'function') process.nextTick(cb)
      return false
    }
    this[kRaw] ??= new RawResponse(res)
    this[kRaw].write(typeof data === 'string' ? Buffer.from(data, encoding ?? 'utf8') : data)
    if (typeof cb === 'function') process.nextTick(cb)
    return true
  }

  cork() {
    this._writableState.corked++
  }

  uncork() {
    if (this._writableState.corked > 0) this._writableState.corked--
  }

  pause() {
    return this
  }

  resume() {
    return this
  }

  isPaused() {
    return false
  }

  setTimeout(msecs, callback) {
    this.timeout = msecs
    if (this[kTimer] !== null) {
      clearTimeout(this[kTimer])
      this[kTimer] = null
    }
    if (msecs > 0) {
      this[kTimer] = setTimeout(emitSocketTimeout, msecs, this)
      this[kTimer].unref()
    }
    if (typeof callback === 'function') {
      if (msecs === 0) {
        this.removeListener('timeout', callback)
      } else {
        this.once('timeout', callback)
      }
    }
    return this
  }

  _unrefTimer() {}

  setNoDelay() {
    return this
  }

  setKeepAlive() {
    return this
  }

  ref() {
    return this
  }

  unref() {
    return this
  }

  destroySoon() {
    this.end()
  }

  end(data, encoding, cb) {
    if (typeof data === 'function') {
      cb = data
    } else if (typeof encoding === 'function') {
      cb = encoding
    }
    if (data != null && typeof data !== 'function') this.write(data, encoding)
    if (this.writable) {
      this.writable = false
      const res = this[kResponse]
      if (this[kRaw] !== null) {
        this[kRaw].finish()
      } else if (res && !res.finished) {
        res._transportAbort(null)
      }
    }
    if (typeof cb === 'function') process.nextTick(cb)
    return this
  }

  destroy(err) {
    if (this.destroyed) return this
    this.destroyed = true
    this.readable = false
    this.writable = false
    this.setTimeout(0)
    const res = this[kResponse]
    if (this[kRaw] !== null) {
      this[kRaw].finish()
    } else if (res && !res.destroyed) {
      res.destroy(err)
    }
    if (err && this.listenerCount('error') > 0) {
      process.nextTick(emitErrorNT, this, err)
    }
    process.nextTick(emitSocketCloseNT, this, !!err)
    return this
  }

  resetAndDestroy() {
    return this.destroy()
  }
}

function emitErrorNT(self, err) {
  self.emit('error', err)
}

function emitSocketTimeout(socket) {
  socket[kTimer] = null
  socket.emit('timeout')
}

function emitSocketCloseNT(self, hadError) {
  self.emit('close', hadError)
}

// Instances pass instanceof net.Socket.
Object.setPrototypeOf(FakeSocket.prototype, net.Socket.prototype)

const kListeningHandle = Object.freeze({})

const knownMethods = new Set(require('http').METHODS)

function requestTimeoutError() {
  const error = new Error('Request timeout')
  error.code = 'ERR_HTTP_REQUEST_TIMEOUT'
  return error
}

const clientErrorResponses = {
  HPE_HEADER_OVERFLOW: 'HTTP/1.1 431 Request Header Fields Too Large\r\nConnection: close\r\n\r\n',
  ERR_HTTP_REQUEST_TIMEOUT: 'HTTP/1.1 408 Request Timeout\r\nConnection: close\r\n\r\n',
}

// socketOnError() in node:http, for a RawSocket
function socketOnError(socket, err) {
  const server = socket.server
  socket.on('error', noop)
  if (!server.emit('clientError', err, socket)) {
    if (socket.writable && socket.bytesWritten === 0) {
      socket.write(clientErrorResponses[err.code] ?? 'HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n')
    }
    socket.destroy(err)
  }
}

function noop() {}

// The socket of a connection the transport took over from hyper before any
// request (a request timeout): writes go to the connection as raw bytes.
// A plain EventEmitter: net.Socket's accessors need a real handle.
class RawSocket extends EventEmitter {
  constructor(server, id) {
    super()
    this.server = server
    this._id = id
    this.writable = true
    this.readable = false
    this.destroyed = false
    this.bytesWritten = 0
    this.bytesRead = 0
    this._httpMessage = null
    if (server._compatSecure) this.encrypted = true
  }

  write(data, encoding, cb) {
    if (typeof encoding === 'function') {
      cb = encoding
      encoding = undefined
    }
    if (!this.writable) {
      if (typeof cb === 'function') process.nextTick(cb)
      return false
    }
    const buffer = typeof data === 'string' ? Buffer.from(data, encoding ?? 'utf8') : data
    this.bytesWritten += buffer.length
    this.server._rawWrite(this._id, buffer)
    if (typeof cb === 'function') process.nextTick(cb)
    return true
  }

  end(data, encoding, cb) {
    if (typeof data === 'function') {
      cb = data
      data = undefined
    } else if (typeof encoding === 'function') {
      cb = encoding
      encoding = undefined
    }
    if (data != null) this.write(data, encoding)
    if (this.writable) {
      this.writable = false
      this.server._rawEnd(this._id)
      process.nextTick(emitSocketCloseNT, this, false)
    }
    if (typeof cb === 'function') process.nextTick(cb)
    return this
  }

  destroy(err) {
    if (this.destroyed) return this
    this.destroyed = true
    this.writable = false
    this.server._rawDestroy(this._id)
    process.nextTick(emitSocketCloseNT, this, !!err)
    return this
  }

  destroySoon() {
    return this.end()
  }

  setTimeout() {
    return this
  }

  setNoDelay() {
    return this
  }

  setKeepAlive() {
    return this
  }

  address() {
    return this.server.address() ?? {}
  }
}

function parseError(code, reason) {
  const error = new Error(`Parse Error: ${reason}`)
  error.code = code
  error.reason = reason
  error.bytesParsed = 0
  error.rawPacket = undefined
  return error
}

// Approximate size of the request head, for maxHeaderSize
function headSize(req) {
  let size = req.method.length + req.url.length + 12
  const raw = req.rawHeaders
  for (let i = 0; i < raw.length; i++) size += raw[i].length + 2
  return size
}

// Like socketOnTimeout() in node:http
function socketOnTimeout() {
  const req = this[kRequest]
  const reqTimeout = !req.complete && req.emit('timeout', this)
  const res = this._httpMessage
  const resTimeout = res !== null && res.emit('timeout', this)
  const serverTimeout = this.server.emit('timeout', this)
  if (!reqTimeout && !resTimeout && !serverTimeout) this.destroy()
}

// A raw HTTP/1 response written to a request's socket (a hijacked reply, a
// 'clientError' handler), sent as the request's response: hyper frames the
// bytes on the wire. Like on node:http, the ServerResponse is bypassed (no
// 'finish', so no response hooks) and the connection is not reused. The
// body ends after Content-Length bytes, or when the socket ends.
class RawResponse {
  constructor(res) {
    this.res = res
    this.head = null
    this.remaining = -1
    this.connection = false
    this.done = false
  }

  write(chunk) {
    if (this.done) return
    if (this.head !== true) {
      const data = this.head === null ? chunk : Buffer.concat([this.head, chunk])
      const end = data.indexOf('\r\n\r\n')
      if (end === -1) {
        this.head = data
        return
      }
      this.head = true
      this.writeHead(data.toString('latin1', 0, end))
      chunk = data.subarray(end + 4)
    }
    if (this.remaining >= 0) chunk = chunk.subarray(0, this.remaining)
    if (chunk.length > 0) {
      this.res._transportData(Buffer.from(chunk))
      if (this.remaining >= 0) this.remaining -= chunk.length
    }
    if (this.remaining === 0) this.finish()
  }

  writeHead(text) {
    const lines = text.split('\r\n')
    const status = /^HTTP\/\d\.\d (\d{3})/.exec(lines[0])
    const headers = []
    for (let i = 1; i < lines.length; i++) {
      const colon = lines[i].indexOf(':')
      if (colon <= 0) continue
      const name = lines[i].slice(0, colon).trim()
      const value = lines[i].slice(colon + 1).trim()
      const lower = name.toLowerCase()
      // hyper does the framing
      if (lower === 'transfer-encoding') continue
      if (lower === 'content-length') this.remaining = Number(value)
      if (lower === 'connection') this.connection = true
      headers.push(name, value)
    }
    // The socket was taken over: like on node:http, it is not reused
    if (!this.connection) headers.push('Connection', 'close')
    const req = this.res.req
    this.res._headerSent = true
    req[kServer]._queueHeadersEvent(req[kRequestId], status === null ? 502 : Number(status[1]), headers, false)
  }

  // Sends what was written so far as the complete response
  finish() {
    if (this.done) return
    this.done = true
    const res = this.res
    if (this.head !== true) {
      // Only part of a head: nothing usable
      res._transportAbort(null)
    } else if (!res.finished) {
      res.finished = true
      res._transportEnd()
    }
    process.nextTick(emitCloseNT, res)
  }
}

function abortRequest(req) {
  req[kConnectionClosed] = true
  const res = req[kResponse]
  const socket = req.socket
  if (socket !== null && !socket.destroyed) {
    socket.setTimeout(0)
    socket.destroyed = true
    socket.readable = false
    socket.writable = false
    process.nextTick(emitNT, socket, 'close', false)
  }
  req.destroy(connResetException('aborted'))
  if (res !== null && !res._closed) {
    // Later writes fail like on a destroyed socket
    res.destroyed = true
    process.nextTick(emitCloseNT, res)
  }
}

function connResetException(message) {
  const error = new Error(message)
  error.code = 'ECONNRESET'
  return error
}

function emitNT(emitter, event, arg) {
  emitter.emit(event, arg)
}

// Code of a bind failure from the transport, which reports io::Error text
function listenErrorCode(err) {
  const message = String(err?.message)
  if (/address already in use/i.test(message)) return 'EADDRINUSE'
  if (/permission denied/i.test(message)) return 'EACCES'
  if (/cannot assign requested address/i.test(message)) return 'EADDRNOTAVAIL'
  return undefined
}

const listenErrnos = { EADDRINUSE: -98, EACCES: -13, EADDRNOTAVAIL: -99 }

// The error net.Server emits for a failed listen
function toListenError(err, host, port) {
  const code = listenErrorCode(err)
  if (code === undefined) return err
  const address = host ?? '::'
  const error = new Error(`listen ${code}: ${err.message.replace(/^Failed to bind: /, '')} ${address}:${port}`)
  error.code = code
  error.errno = listenErrnos[code]
  error.syscall = 'listen'
  error.address = address
  error.port = port
  return error
}

// new.target for the requests and responses of a handler that carries its
// own prototypes for them, built on the compat classes: Express's app has
// app.request and app.response, and its Object.setPrototypeOf() of every
// request and response costs as much as a quarter of the compat server's
// work per request, unless they already have them. Null for other handlers.
function protoTargets(handler) {
  const request = handler?.request
  const response = handler?.response
  if (!IncomingMessage.prototype.isPrototypeOf(request) || !ServerResponse.prototype.isPrototypeOf(response))
    return null
  function req() {}
  req.prototype = request
  function res() {}
  res.prototype = response
  return { req, res }
}

function drainCallbacks(server) {
  const callbacks = server._compatCallbacks
  server._compatCallbacks = []
  server._compatTick = false
  for (let i = 0; i < callbacks.length; i++) {
    callbacks[i]()
  }
}

// Turns a batched server class into one that hands node:http request and
// response objects to its handler
const { Http2Session, Http2Stream } = require('./http2.js')

function withNodeCompat(Base) {
  return class NodeCompatServer extends Base {
    constructor(handler, options = {}) {
      // node:http semantics replace the transport's handler deadline (503)
      // and head timeout: headersTimeout/requestTimeout below
      super(handler, { ...options, requestTimeoutMs: 0, headersTimeoutMs: 0 })
      // Header values are latin1 strings, like on node:http
      this._headerParsers = this._headerParsers.map(() => new HeaderParser('latin1'))
      // IncomingMessage keeps the array it is given as its rawHeaders
      this._shareHeads = false
      // Write callbacks (and with them 'finish') run once per batch, after
      // the responses written during it are queued
      this._compatCallbacks = []
      this._compatTick = false
      // protoTargets() of the handler, on the first request
      this._protoTargets = undefined
      this._compatCloses = []
      this._compatSecure = options.key != null && options.cert != null
      this._compatResponseOptions = {
        highWaterMark: options.highWaterMark,
        rejectNonStandardBodyWrites: options.rejectNonStandardBodyWrites ?? false,
      }
      this._compatLenient = options.insecureHTTPParser === true || options.httpValidation === 'relaxed'
      this._compatUniqueHeaders = parseUniqueHeadersOption(options.uniqueHeaders)
      this.joinDuplicateHeaders = options.joinDuplicateHeaders ?? false
      this.maxHeadersCount = null
      // http.Server settings. The transport applies its own limits; these
      // are kept for code that reads or sets them
      this.timeout = 0
      this.keepAliveTimeout = options.keepAliveTimeout ?? 5000
      this.requestTimeout = options.requestTimeout ?? 300_000
      this.headersTimeout = options.headersTimeout ?? Math.min(60_000, this.requestTimeout)
      this.connectionsCheckingInterval = options.connectionsCheckingInterval ?? 30_000
      this.maxRequestsPerSocket = options.maxRequestsPerSocket ?? 0
      // RFC 7230 5.4: HTTP/1.1 requests without Host get a 400
      this.requireHostHeader = options.requireHostHeader ?? true
      // hyper enforces the header size limit, but not below 8 KiB
      this._maxHeaderSize = options.maxHeaderSize > 0 && options.maxHeaderSize < 8192 ? options.maxHeaderSize : 0
      this._closing = false
      // A bodyless request between its start and its end, which the
      // dispatch loop delivers back to back
      this._compatBodyless = null
      // Requests whose response is not complete, for client aborts
      this._inflight = new IdMap()
      this._maxStartedId = -1
      this._earlyAborts = new Set()
      // Responses started by the batch being dispatched and not ended yet
      this._batchOpen = 0
      this._batchGeneration = 0
      // node:http2 servers: the HTTP/2 sessions, by id
      this._compatHttp2 = options.http2 === true
      this._sessions = new Map()
      if (this._compatHttp2) {
        // Http2Server is a net.Server: no http.Server connection methods
        // (Fastify closes its sessions instead)
        this.closeAllConnections = undefined
        this.closeIdleConnections = undefined
      }
    }

    // An HTTP/2 session opened. Its first request head can overtake this
    // on the other stream: whichever comes first creates it
    _handleSessionOpened(id) {
      this._sessionFor(id)
    }

    _sessionFor(id) {
      let session = this._sessions.get(id)
      if (session === undefined) {
        session = new Http2Session(this, id, this._compatSecure)
        this._sessions.set(id, session)
        // Before the session's first request is handled
        this.emit('session', session)
        session.emit('connect', session)
      }
      return session
    }

    _handleSessionClosed(id) {
      const session = this._sessions.get(id)
      if (session === undefined) return
      this._sessions.delete(id)
      session._closed()
    }

    // Readable 'end' (and with it many responses) arrives on later ticks:
    // when handlers left responses open, wait for the tick queue so the
    // responses those ticks produce leave in the same batch
    _drainTicksBeforeFlush() {
      const open = this._batchOpen
      this._batchOpen = 0
      this._batchGeneration++
      return open > 0
    }

    // net.Server.listen() signatures: ([port][, host][, backlog][, cb]) and
    // (options[, cb]). Binding is synchronous, so address() works right
    // away; 'listening' (or 'error') is emitted on the next tick like
    // node:http. Pipes and handles are not supported.
    listen(...args) {
      const cb = typeof args[args.length - 1] === 'function' ? args.pop() : undefined
      let port
      let host
      let path
      if (args[0] !== null && typeof args[0] === 'object') {
        port = args[0].port
        host = args[0].host
        path = args[0].path
      } else if (typeof args[0] === 'string' && !/^[0-9]+$/.test(args[0].trim())) {
        // listen(path): a unix socket
        path = args[0]
      } else {
        port = args[0]
        if (typeof args[1] === 'string') host = args[1]
      }
      if (typeof port === 'string' && /^[0-9]+$/.test(port.trim())) port = Number(port)
      port ??= 0
      if (path == null && (!Number.isInteger(port) || port < 0 || port > 65535)) {
        // Pipes (string paths) are not supported either
        throw new ERR_SOCKET_BAD_PORT('options.port', port)
      }
      if (this._running) throw new ERR_SERVER_ALREADY_LISTEN()

      if (cb) this.once('listening', cb)
      try {
        if (path != null) {
          this._bindPath(path)
        } else if (host == null || host === '') {
          // Like net.Server: the unspecified IPv6 address, which also
          // accepts IPv4, or the IPv4 one without IPv6
          try {
            this._bind(port, '::')
          } catch (err) {
            if (listenErrorCode(err) === 'EADDRINUSE') throw err
            this._bind(port, '0.0.0.0')
          }
        } else {
          this._bind(port, host)
        }
      } catch (err) {
        process.nextTick(emitNT, this, 'error', toListenError(err, host, port))
        return this
      }
      this._closing = false
      process.nextTick(emitNT, this, 'listening')
      return this
    }

    // Unix sockets (the host is ignored)
    _bindPath(path) {
      this._bind(0, '127.0.0.1', path)
    }

    get listening() {
      return this._running === true && !this._closing
    }

    // net.Server has a handle while it listens, and some code (supertest)
    // only closes servers that do
    get _handle() {
      return this._running ? kListeningHandle : null
    }

    address() {
      return this.listening ? this._address : null
    }

    // Like net.Server: 'close' is emitted once the server stopped; cb gets
    // ERR_SERVER_NOT_RUNNING when it was not listening
    close(cb) {
      const listening = this.listening
      if (typeof cb === 'function') {
        if (!listening) {
          this.once('close', () => cb(new ERR_SERVER_NOT_RUNNING()))
        } else {
          this.once('close', cb)
        }
      }
      if (listening) {
        // Like http.Server.close()
        this.closeIdleConnections?.()
        this._closing = true
        this._shutdown().then(
          () => this.emit('close'),
          (err) => this.emit('error', err),
        )
      } else if (!this._closing) {
        process.nextTick(emitNT, this, 'close')
      }
      return this
    }

    // Drops every connection, in-flight requests included (thread
    // transport; close() already closes idle connections)
    closeAllConnections() {
      this._native?.closeAllConnections?.()
    }

    closeIdleConnections() {}

    getConnections(cb) {
      if (typeof cb === 'function') process.nextTick(cb, null, 0)
      return this
    }

    setTimeout(msecs, callback) {
      this.timeout = msecs
      if (typeof callback === 'function') this.on('timeout', callback)
      return this
    }

    ref() {
      this._setRef(true)
      return this
    }

    unref() {
      this._setRef(false)
      return this
    }

    // A connection sent no complete request head within headersTimeout or
    // requestTimeout: like onRequestTimeout() in node:http, 'clientError'
    // listeners get a socket writing raw bytes to the connection
    _handleConnectionTimeout(id) {
      socketOnError(new RawSocket(this, id), requestTimeoutError())
    }

    // A request did not arrive in full within requestTimeout
    _handleRequestTimeout(id) {
      const req = this._inflight.get(id)
      if (req === undefined) return
      const err = requestTimeoutError()
      if (this.listenerCount('clientError') > 0) {
        this.emit('clientError', err, req.socket)
        return
      }
      const res = req[kResponse]
      if (!res.headersSent) {
        res.writeHead(408, ['Connection', 'close'])
        res.end()
      } else {
        req.socket.destroy(err)
      }
    }

    // Like socketOnError() in node:http for a parse error: 'clientError'
    // listeners get the socket (and usually write a raw response to it),
    // without listeners the client gets a 400 (431 for header overflow)
    _compatClientError(req, res, err) {
      if (this.listenerCount('clientError') > 0) {
        this.emit('clientError', err, req.socket)
        return
      }
      res.writeHead(err.code === 'HPE_HEADER_OVERFLOW' ? 431 : 400, ['Connection', 'close'])
      res.end()
    }

    _busyRequests() {
      return Array.from(this._inflight.keys())
    }

    // Client address of a request
    _compatPeer(id) {
      return this._peerAddress(id) ?? null
    }

    // Like socketOnClose() in node:http: in-flight requests are destroyed
    // with an 'aborted' ECONNRESET, their responses and socket close
    _handleRequestAborted(id) {
      this._pendingBodies.delete(id)
      const req = this._inflight.get(id)
      if (req === undefined) {
        // The abort overtook the request head on the other stream
        if (id > this._maxStartedId) this._earlyAborts.add(id)
        return
      }
      this._inflight.delete(id)
      this._requests.delete(id)
      if (this._compatBodyless === req) this._compatBodyless = null
      abortRequest(req)
    }

    _compatSocket(req) {
      return new FakeSocket(this, req)
    }

    _compatClose(res) {
      if (this._compatCloses.push(res) === 1) {
        process.nextTick(emitCloses, this)
      }
    }

    _compatDefer(callback) {
      this._compatCallbacks.push(callback)
      if (!this._compatTick) {
        this._compatTick = true
        process.nextTick(drainCallbacks, this)
      }
    }

    _handleRequestStart(id, event) {
      if (this._protoTargets === undefined) this._protoTargets = protoTargets(this._handler)
      const targets = this._protoTargets
      const req = targets === null ? new IncomingMessage(this) : Reflect.construct(IncomingMessage, [this], targets.req)
      req[kRequestId] = id
      req[kBatchGeneration] = this._batchGeneration
      this._batchOpen++
      if (event.isH2) {
        req.httpVersionMajor = 2
        req.httpVersionMinor = 0
        req.httpVersion = '2.0'
      } else if (event.isHttp10) {
        req.httpVersionMajor = 1
        req.httpVersionMinor = 0
        req.httpVersion = '1.0'
      } else {
        req.httpVersionMajor = 1
        req.httpVersionMinor = 1
        req.httpVersion = '1.1'
      }
      req.joinDuplicateHeaders = this.joinDuplicateHeaders
      req.url = event.url
      req.upgrade = false
      const raw = event.rawHeaders
      let n = raw.length
      if (this.maxHeadersCount > 0 && n > this.maxHeadersCount * 2) {
        n = this.maxHeadersCount * 2
      }
      req._addHeaderLines(raw, n)
      req.method = event.method
      if (event.session !== 0) {
        const session = this._sessionFor(event.session)
        session._refreshTimeout()
        req.authority = req.headers[':authority']
        req.scheme = req.headers[':scheme']
      }

      if (event.hasBody) {
        this._requests.set(id, req)
      } else {
        this._compatBodyless = req
      }
      this._inflight.set(id, req)
      this._maxStartedId = id

      const res =
        targets === null
          ? new ServerResponse(req, this._compatResponseOptions)
          : Reflect.construct(ServerResponse, [req, this._compatResponseOptions], targets.res)
      req[kResponse] = res
      res._keepAliveTimeout = this.keepAliveTimeout
      res._maxRequestsPerSocket = this.maxRequestsPerSocket
      if (req.httpVersionMajor === 2) res._connectionHeaders = false
      if (event.session !== 0) {
        const session = this._sessions.get(event.session)
        req.stream = res.stream = new Http2Stream(session, req, res)
        res.once('finish', () => session._refreshTimeout())
      }
      if (this._compatLenient) res._lenientHeaders = true
      if (this._compatUniqueHeaders !== null) res[kUniqueHeaders] = this._compatUniqueHeaders

      // Requests node:http's parser rejects, which hyper accepts (HTTP/2
      // takes any method)
      if (req.httpVersionMajor !== 2 && !knownMethods.has(req.method)) {
        this._compatClientError(req, res, parseError('HPE_INVALID_METHOD', 'Invalid method encountered'))
        return
      }
      if (this._maxHeaderSize > 0 && headSize(req) > this._maxHeaderSize) {
        this._compatClientError(req, res, parseError('HPE_HEADER_OVERFLOW', 'Header overflow'))
        return
      }

      // Like parserOnIncoming() in node:http
      if (
        this.requireHostHeader &&
        req.httpVersionMajor === 1 &&
        req.httpVersionMinor === 1 &&
        getRawHeader(req, 'host', false) === undefined
      ) {
        res.writeHead(400, ['Connection', 'close'])
        res.end()
        return
      }

      try {
        if (this.timeout > 0) {
          const socket = req.socket
          socket.on('timeout', socketOnTimeout)
          socket.setTimeout(this.timeout)
        }
        this.emit('request', req, res)
        this._handler(req, res)
        if (this._earlyAborts.size !== 0 && this._earlyAborts.delete(id)) this._handleRequestAborted(id)
      } catch (err) {
        console.error('Handler error:', err)
        if (!res.finished) {
          if (!res.headersSent) {
            res.statusCode = 500
            res.setHeader('content-type', 'text/plain')
            res.end('Internal Server Error')
          } else {
            res.end()
          }
        }
      }
    }

    _handleRequestData(id, body) {
      const req = this._requests.get(id)
      if (req !== undefined && !req._dumped) {
        // A Readable keeps chunks until they are read, but the thread
        // transport's chunks are views of a read buffer it reuses
        req.push(this._stableBodyChunks ? body : Buffer.from(body))
        // What IncomingMessage#_read() records once someone reads, which a
        // body and its end in the same batch would skip.
        if (req.readableFlowing) req._consuming = true
      }
    }

    _handleRequestEnd(id) {
      let req = this._compatBodyless
      if (req !== null && req[kRequestId] === id) {
        this._compatBodyless = null
      } else {
        req = this._requests.get(id)
        if (req === undefined) return
        this._requests.delete(id)
      }
      req.complete = true
      const state = req._readableState
      if (
        EOF_TICKS_FOR_NOBODY &&
        state.length === 0 &&
        state.flowing !== true &&
        !state.readableListening &&
        !state.emittedReadable &&
        !state.ended &&
        !state.destroyed &&
        state.sync &&
        state.decoder == null
      ) {
        // Nobody reads it, and nothing was ever in it: what push(null)
        // leaves behind, without the tick in which it would emit
        // 'readable' to no one. Whoever reads it later finds its end (a
        // 'readable' listener added before that tick would have got the
        // event first; it gets 'end' alone, as one added after it does).
        // Where push(null) schedules no such tick, it does all of this.
        state.reading = false
        state.ended = true
        state.needReadable = false
        return
      }
      req.push(null)
    }

    // Requests stay registered until their body ends, also after the
    // response: node:http delivers the rest of the body
    _cleanup(id) {}
  }
}

module.exports = {
  FakeSocket,
  IncomingMessage,
  ServerResponse,
  withNodeCompat,
}
