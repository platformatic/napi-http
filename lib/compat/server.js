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
const dc = require('diagnostics_channel')
const net = require('net')
const {
  STATUS_CODES,
  codes: {
    ERR_HTTP_HEADERS_SENT,
    ERR_HTTP_INVALID_STATUS_CODE,
    ERR_HTTP_SOCKET_ASSIGNED,
    ERR_HTTP_SOCKET_ENCODING,
    ERR_INVALID_ARG_TYPE,
    ERR_INVALID_ARG_VALUE,
    ERR_INVALID_CHAR,
    ERR_SERVER_ALREADY_LISTEN,
    ERR_SERVER_NOT_RUNNING,
    ERR_SOCKET_BAD_PORT,
  },
  checkInvalidHeaderChar,
  continueExpression,
  validateInteger,
} = require('./common.js')
const { Readable, Duplex } = require('stream')
const { IdMap } = require('../id-map.js')
const { HeaderParser, REQUEST_APART_MIN, checkHeaderList } = require('../batched.js')
const {
  IncomingMessage,
  kBatchGeneration,
  kBodyPaused,
  kConnectionClosed,
  kDetachAbortSignal,
  kRequestId,
  kResponse,
  kServer,
  kSocket,
  getRawHeader,
  resumeBody,
} = require('./incoming.js')
const {
  OutgoingMessage,
  kOutHeaders,
  kUniqueHeaders,
  parseUniqueHeadersOption,
  validateHeaderName,
  validateHeaderValue,
} = require('./outgoing.js')

// What a server's listeners ask of its connections (FEATURE_* in
// src/lib.rs), and the request flag it answers with (SPECIAL_*, after the
// shift HeaderParser gives them)
const FEATURE_CHECK_CONTINUE = 1
const FEATURE_UPGRADE = 2
const FEATURE_CONNECT = 4
// What hyper refuses as a request is ours to answer, as node:http does
const FEATURE_CLIENT_ERROR = 8
const SPECIAL_BODY_WAITS = 1
// The request's connection is ours to take: an 'upgrade' or a 'connect'
const SPECIAL_UPGRADE = 2
// The request head is larger than maxHeaderSize (local transport)
const SPECIAL_OVERFLOW = 4
// The request came after close(), on a connection that close() left open
const SPECIAL_AFTER_CLOSE = 8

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
  // The transport reads the request body when writeContinue() says so
  this._bodyWaits = false

  if (onResponseCreatedChannel.hasSubscribers) {
    onResponseCreatedChannel.publish({ request: req, response: this })
  }

  if (req.httpVersionMajor < 1 || (req.httpVersionMajor === 1 && req.httpVersionMinor < 1)) {
    this.shouldKeepAlive = false
  }

  // Not a request of a compat server: the response was built by hand, as
  // light-my-request (Fastify's inject()) and other test tools do under
  // the preload. It writes itself to the socket it is assigned.
  if (req[kServer] === undefined) makeStandalone(this, req)
}
Object.setPrototypeOf(ServerResponse.prototype, OutgoingMessage.prototype)
Object.setPrototypeOf(ServerResponse, OutgoingMessage)

// The transport hooks of a response with no server: what upstream does
// with its socket. They are the response's own properties, so that the
// responses of a server (every other one) pay nothing for them.
const standaloneHooks = {
  _transportHead() {
    socketCork(this)
    socketWrite(this, this._header, 'latin1')
  },
  _transportData(data) {
    socketCork(this)
    if (this.chunkedEncoding) {
      socketWrite(this, data.length.toString(16) + '\r\n', 'latin1')
      socketWrite(this, data)
      socketWrite(this, '\r\n', 'latin1')
    } else {
      socketWrite(this, data)
    }
  },
  _transportTakesString() {
    return false
  },
  _transportCallback(callback) {
    process.nextTick(callback)
  },
  _transportEnd() {
    if (this._hasBody && this.chunkedEncoding) socketWrite(this, '0\r\n' + this._trailer + '\r\n', 'latin1')
    // The whole response leaves with its end
    const socket = this.socket
    if (socket && socket.writableCorked) socket.uncork()
  },
  _transportCutShort() {
    this._transportEnd()
  },
  _transportWrote() {
    return true
  },
  _transportAbort() {},
  _transportInterim(head) {
    socketWrite(this, head, 'latin1')
  },
  _transportContinue() {
    socketWrite(this, 'HTTP/1.1 100 Continue\r\n\r\n', 'latin1')
  },
  _afterFinish() {},
  _lazySocket() {
    return null
  },
  // What was written before a socket was assigned
  _flush() {
    const socket = this.socket
    const output = this.outputData
    if (!socket || !socket.writable || output.length === 0) return
    this.outputData = []
    this.outputSize = 0
    for (let i = 0; i < output.length; i++) socket.write(output[i].data, output[i].encoding)
  },
}

function makeStandalone(res, req) {
  res._standalone = true
  if (req.httpVersionMajor < 1 || (req.httpVersionMajor === 1 && req.httpVersionMinor < 1)) {
    res.useChunkedEncodingByDefault = /(?:^|\W)chunked(?:$|\W)/i.test(req.headers?.te)
  }
  for (const name in standaloneHooks) {
    Object.defineProperty(res, name, {
      __proto__: null,
      configurable: true,
      writable: true,
      enumerable: false,
      value: standaloneHooks[name],
    })
  }
}

// Like upstream's write(): what is written in a tick leaves together at
// its end, and not at all if the response is destroyed before
function socketCork(res) {
  const socket = res.socket
  if (socket && typeof socket.cork === 'function' && !socket.writableCorked) {
    socket.cork()
    process.nextTick(socketUncork, socket)
  }
}

function socketUncork(socket) {
  socket.uncork()
}

function socketWrite(res, data, encoding) {
  const socket = res.socket
  if (socket && socket._httpMessage === res && socket.writable) {
    socket.write(data, encoding)
  } else {
    res.outputData.push({ data, encoding, callback: null })
    res.outputSize += data.length
  }
}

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

ServerResponse.prototype._transportWrote = function _transportWrote(length) {
  // Nothing goes out anymore, and nothing comes back
  if (this._aborted) return true
  const req = this.req
  return req[kServer]._wrote(this, req[kRequestId], length)
}

ServerResponse.prototype._transportEnd = function _transportEnd() {
  const req = this.req
  const server = req[kServer]
  if (req[kBatchGeneration] === server._batchGeneration) server._batchOpen--
  server._inflight.delete(req[kRequestId])
  if (this._marked !== 0) server._drains.delete(req[kRequestId])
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

// The head is with the transport and promises a body that does not come.
// The response stays open for the head to reach the client (a reset in the
// batch of the head would take it along), then the connection is reset.
ServerResponse.prototype._transportCutShort = function _transportCutShort() {
  setTimeout(cutShort, CUT_SHORT_DELAY, this)
}

// node:http would leave the client waiting until the keep-alive timeout
const CUT_SHORT_DELAY = 10

function cutShort(res) {
  const req = res.req
  const server = req[kServer]
  if (server._inflight.get(req[kRequestId]) === req) server._queueResetEvent(req[kRequestId])
  res._transportEnd()
}

// Like resOnFinish() in lib/_http_server.js
ServerResponse.prototype._afterFinish = function _afterFinish() {
  const req = this.req
  if (onResponseFinishChannel.hasSubscribers) {
    onResponseFinishChannel.publish({ request: req, response: this, socket: req.socket, server: req[kServer] })
  }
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

// Interim responses (102, 103). hyper has none on HTTP/1: the transport
// writes these bytes between hyper's own, ahead of the response. Not on
// HTTP/2, where hyper gives no way to send them: there they only validate
// and call back.
ServerResponse.prototype.writeInformation = function writeInformation(statusCode, headers, cb) {
  if (this._header) {
    throw new ERR_HTTP_HEADERS_SENT('write')
  }

  validateInteger(statusCode, 'statusCode', 100, 199)
  if (statusCode === 101) {
    throw new ERR_HTTP_INVALID_STATUS_CODE(statusCode)
  }

  const statusMessage = STATUS_CODES[statusCode] || 'unknown'
  let head = `HTTP/1.1 ${statusCode} ${statusMessage}\r\n`

  const lenient = this._isLenientHeaderValidation()
  if (headers !== undefined && headers !== null) {
    if (Array.isArray(headers)) {
      if (headers.length && Array.isArray(headers[0])) {
        for (let i = 0; i < headers.length; i++) {
          const entry = headers[i]
          head += processInformationHeader(entry[0], entry[1], lenient)
        }
      } else {
        if (headers.length % 2 !== 0) {
          throw new ERR_INVALID_ARG_VALUE('headers', headers)
        }
        for (let i = 0; i < headers.length; i += 2) {
          head += processInformationHeader(headers[i], headers[i + 1], lenient)
        }
      }
    } else {
      validateObject(headers, 'headers')
      const keys = Object.keys(headers)
      for (let i = 0; i < keys.length; i++) {
        const key = keys[i]
        head += processInformationHeader(key, headers[key], lenient)
      }
    }
  }

  head += '\r\n'

  this._transportInterim(head)
  if (typeof cb === 'function') process.nextTick(cb)
  return true
}

function processInformationHeader(name, value, lenient) {
  validateHeaderName(name)
  validateHeaderValue(name, value, lenient)
  return `${name}: ${value}\r\n`
}

function validateObject(value, name) {
  if (value === null || Array.isArray(value) || typeof value !== 'object') {
    throw new ERR_INVALID_ARG_TYPE(name, 'Object', value)
  }
}

// From lib/internal/validators.js
const linkValueRegExp = /^(?:<[^>\r\n]*>)(?:\s*;\s*[^;"\s]+(?:=(")?[^;"\s]*\1)?)*$/

function validateLinkHeaderFormat(value, name) {
  if (typeof value === 'undefined' || !linkValueRegExp.test(value)) {
    throw new ERR_INVALID_ARG_VALUE(
      name,
      value,
      'must be an array or string of format "</styles.css>; rel=preload; as=style"',
    )
  }
}

function validateLinkHeaderValue(hints) {
  if (typeof hints === 'string') {
    validateLinkHeaderFormat(hints, 'hints')
    return hints
  } else if (Array.isArray(hints)) {
    for (let i = 0; i < hints.length; i++) validateLinkHeaderFormat(hints[i], 'hints')
    return hints.join(', ')
  }

  throw new ERR_INVALID_ARG_VALUE(
    'hints',
    hints,
    'must be an array or string of format "</styles.css>; rel=preload; as=style"',
  )
}

ServerResponse.prototype._transportInterim = function _transportInterim(head) {
  const req = this.req
  if (req.httpVersionMajor >= 2 || this.destroyed || this._aborted === true) return
  req[kServer]._writeInterim(req[kRequestId], Buffer.from(head, 'latin1'))
}

// hyper sends `100 Continue` by itself when the body of a request that
// expects it is first read: at once, unless the server has a
// 'checkContinue' listener. The body then waits for this call.
ServerResponse.prototype.writeContinue = function writeContinue(cb) {
  if (this._header) {
    throw new ERR_HTTP_HEADERS_SENT('write')
  }
  this._transportContinue()
  this._sent100 = true
  if (typeof cb === 'function') process.nextTick(cb)
}

ServerResponse.prototype._transportContinue = function _transportContinue() {
  if (this._bodyWaits === true) {
    this._bodyWaits = false
    const req = this.req
    if (!this.destroyed && this._aborted !== true) req[kServer]._readBody(req[kRequestId])
  }
}

ServerResponse.prototype.writeProcessing = function writeProcessing(cb) {
  this.writeInformation(102, null, cb)
}

ServerResponse.prototype.writeEarlyHints = function writeEarlyHints(hints, cb) {
  validateObject(hints, 'hints')

  if (hints.link === null || hints.link === undefined) {
    return
  }

  const link = validateLinkHeaderValue(hints.link)

  if (link.length === 0) {
    return
  }

  if (checkInvalidHeaderChar(link)) {
    throw new ERR_INVALID_CHAR('header content', 'Link')
  }

  const headers = { __proto__: null, Link: link }
  const keys = Object.keys(hints)
  for (let i = 0; i < keys.length; i++) {
    const key = keys[i]
    if (key !== 'link') {
      headers[key] = hints[key]
    }
  }

  this.writeInformation(103, headers, cb)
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
    // node:http order: the socket's 'error', the response's 'close', the
    // socket's 'close'
    if (err && this.listenerCount('error') > 0) {
      process.nextTick(emitErrorNT, this, err)
    }
    process.nextTick(emitSocketCloseNT, this, !!err)
    if (this[kRaw] !== null) {
      this[kRaw].finish()
    } else if (res && !res.destroyed) {
      res.destroy(err)
    }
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
  // A response destroyed with its socket closes first, as on node:http
  // (where the response listens for the socket's 'close')
  const res = self[kResponse]
  if (res && res.destroyed && !res._closed) {
    res._closed = true
    res.emit('close')
  }
  self.emit('close', hadError)
}

// Instances pass instanceof net.Socket.
Object.setPrototypeOf(FakeSocket.prototype, net.Socket.prototype)

const kListeningHandle = Object.freeze({})

const knownMethods = new Set(require('http').METHODS)

// The channels of node:http's server (lib/_http_server.js), with the same
// messages
const onRequestStartChannel = dc.channel('http.server.request.start')
const onResponseCreatedChannel = dc.channel('http.server.response.created')
const onResponseFinishChannel = dc.channel('http.server.response.finish')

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

// What may wait in the transport for a slow client before writes wait too
const RAW_WRITE_HIGH_WATER = 64 * 1024

const kRawId = Symbol('kRawId')
const kRawPaused = Symbol('kRawPaused')
const kRawDrain = Symbol('kRawDrain')
const kRawTimer = Symbol('kRawTimer')
const kRawPeer = Symbol('kRawPeer')

// The socket of an 'upgrade' or 'connect' event: the client connection
// itself, which the transport took from hyper. What the client sends is
// read from it and what is written goes to the client as it is, like on
// the net.Socket (or tls.TLSSocket) of node:http.
class UpgradedSocket extends Duplex {
  constructor(server, id) {
    // Like node:http's sockets: a TCP one stays open for writes after the
    // client ended, a TLS one does not
    super({ allowHalfOpen: !server._compatSecure })
    this.server = server
    this[kRawId] = id
    this[kRawPaused] = false
    this[kRawDrain] = null
    this[kRawTimer] = null
    this[kRawPeer] = null
    this.bytesRead = 0
    this.bytesWritten = 0
    this.timeout = 0
    this.parser = null
    this._httpMessage = null
    if (server._compatSecure) {
      this.encrypted = true
      this.authorized = false
      this.servername = undefined
    }
  }

  get remoteAddress() {
    return this[kRawPeer]?.address ?? undefined
  }
  get remotePort() {
    return this[kRawPeer]?.port ?? undefined
  }
  get remoteFamily() {
    return this[kRawPeer]?.family ?? undefined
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
  get connecting() {
    return false
  }
  get pending() {
    return false
  }
  get readyState() {
    if (this.readable && this.writable) return 'open'
    if (this.readable) return 'readOnly'
    if (this.writable) return 'writeOnly'
    return 'closed'
  }
  get bufferSize() {
    return this.writableLength
  }

  address() {
    return this.server.address() ?? {}
  }

  // From the transport (see _raws in batched.js)
  _onData(chunk) {
    this.bytesRead += chunk.length
    if (this[kRawTimer] !== null) this[kRawTimer].refresh()
    if (!this.push(chunk) && !this[kRawPaused]) {
      this[kRawPaused] = true
      this.server._rawPause(this[kRawId], true)
    }
  }

  _onEnd() {
    this.push(null)
  }

  _onDrained() {
    const callback = this[kRawDrain]
    if (callback !== null) {
      this[kRawDrain] = null
      callback()
    }
  }

  // The connection is gone: both sides ended, or the client left
  _onClosed() {
    this[kRawId] = -1
    if (!this.destroyed) this.destroy()
  }

  _read() {
    if (this[kRawPaused]) {
      this[kRawPaused] = false
      this.server._rawPause(this[kRawId], false)
    }
  }

  _write(chunk, encoding, callback) {
    if (this[kRawId] === -1) return callback()
    this.bytesWritten += chunk.length
    if (this[kRawTimer] !== null) this[kRawTimer].refresh()
    const queued = this.server._rawWrite(this[kRawId], chunk)
    this._writeDone(queued, callback)
  }

  _writev(chunks, callback) {
    if (this[kRawId] === -1) return callback()
    if (this[kRawTimer] !== null) this[kRawTimer].refresh()
    let queued = 0
    for (let i = 0; i < chunks.length; i++) {
      const chunk = chunks[i].chunk
      this.bytesWritten += chunk.length
      queued = this.server._rawWrite(this[kRawId], chunk)
    }
    this._writeDone(queued, callback)
  }

  // Writes wait for a client that reads slower than they come
  _writeDone(queued, callback) {
    if (queued <= RAW_WRITE_HIGH_WATER) return callback()
    this[kRawDrain] = callback
    if (this.server._rawWantDrain(this[kRawId])) this._onDrained()
  }

  _final(callback) {
    if (this[kRawId] !== -1) this.server._rawEnd(this[kRawId])
    callback()
  }

  _destroy(err, callback) {
    this.setTimeout(0)
    const id = this[kRawId]
    if (id !== -1) {
      this[kRawId] = -1
      this.server._raws?.delete(id)
      this.server._rawDestroy(id)
    }
    this[kRawDrain] = null
    callback(err)
  }

  destroySoon() {
    if (this.writable) this.end()
    if (this.writableFinished) this.destroy()
    else this.once('finish', this.destroy)
  }

  resetAndDestroy() {
    return this.destroy()
  }

  setTimeout(msecs, callback) {
    this.timeout = msecs
    if (this[kRawTimer] !== null) {
      clearTimeout(this[kRawTimer])
      this[kRawTimer] = null
    }
    if (msecs > 0) {
      if (typeof callback === 'function') this.once('timeout', callback)
      // An idle socket does not keep the process alive, its connection does
      this[kRawTimer] = setTimeout(emitRawTimeout, msecs, this).unref()
    } else if (typeof callback === 'function') {
      this.removeListener('timeout', callback)
    }
    return this
  }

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
}

function emitRawTimeout(socket) {
  socket[kRawTimer] = null
  socket.emit('timeout')
}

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
      if (!this.writeHead(data.toString('latin1', 0, end))) {
        // A head the transport cannot carry: nothing of it is sent, and
        // the connection is reset
        this.head = null
        this.finish()
        return
      }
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
    // Bytes written to a socket are not validated by anyone: what is no
    // header name or value is left out by the transport, as hyper sends
    // none, and a head with a name or a count over what it carries is no
    // response at all
    try {
      checkHeaderList(headers)
    } catch {
      return false
    }
    const req = this.res.req
    this.res._headerSent = true
    req[kServer]._queueHeadersEvent(req[kRequestId], status === null ? 502 : Number(status[1]), headers, false)
    return true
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

// The failures of a bind that net.Server's users look for, by the number
// the system gives them here (WSA...: what Windows' sockets report), and
// the errno that node puts on each (libuv's)
const listenCodes = new Map()
const listenErrnos = {}
{
  const { errno } = require('node:os').constants
  const byName = new Map([...require('node:util').getSystemErrorMap()].map(([number, [name]]) => [name, number]))
  for (const code of ['EADDRINUSE', 'EACCES', 'EADDRNOTAVAIL']) {
    for (const name of [code, `WSA${code}`]) {
      if (errno[name] !== undefined) listenCodes.set(errno[name], code)
    }
    listenErrnos[code] = byName.get(code)
  }
}

// Code of a bind failure from the transport, which reports io::Error text:
// "Address already in use (os error 98)". The number names the error; the
// words are the C library's (musl: "Address in use") or Windows' own.
function listenErrorCode(err) {
  const message = String(err?.message)
  const number = /\(os error (\d+)\)/.exec(message)
  const code = number ? listenCodes.get(Number(number[1])) : undefined
  if (code !== undefined) return code
  if (/address already in use/i.test(message)) return 'EADDRINUSE'
  if (/permission denied/i.test(message)) return 'EACCES'
  if (/cannot assign requested address/i.test(message)) return 'EADDRNOTAVAIL'
  return undefined
}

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

function compatNewListener(event) {
  const feature =
    event === 'checkContinue'
      ? FEATURE_CHECK_CONTINUE
      : event === 'upgrade'
        ? FEATURE_UPGRADE
        : event === 'connect'
          ? FEATURE_CONNECT
          : 0
  if (feature !== 0 && (this._compatFeatures & feature) === 0) {
    this._compatFeatures |= feature
    this._setFeatures(this._compatFeatures)
  }
}

// Like parserOnIncoming() in node:http for a request with an Expect
// header. Returns whether the request was taken from 'request'.
function compatExpect(server, req, res, special) {
  if (req.httpVersionMajor >= 2) return false
  const expect = getRawHeader(req, 'expect', true)
  if (expect === undefined) return false

  if (continueExpression.test(expect)) {
    res._expect_continue = true
    if ((special & SPECIAL_BODY_WAITS) === 0) {
      // hyper sends `100 Continue` with the first read of the body, which
      // is under way
      res._sent100 = true
      return false
    }
    res._bodyWaits = true
    if (server.listenerCount('checkContinue') > 0) {
      server.emit('checkContinue', req, res)
      return true
    }
    // The listener left since the request came
    res.writeContinue()
    return false
  }
  if (server.listenerCount('checkExpectation') > 0) {
    server.emit('checkExpectation', req, res)
  } else {
    res.writeHead(417)
    res.end()
  }
  return true
}

// Turns a batched server class into one that hands node:http request and
// response objects to its handler
const { Http2Session, Http2Stream } = require('./http2.js')

function withNodeCompat(Base) {
  return class NodeCompatServer extends Base {
    constructor(handler, options = {}) {
      // node:http semantics replace the transport's handler deadline (503)
      // and head timeout: headersTimeout/requestTimeout below
      super(handler ?? noop, { ...options, requestTimeoutMs: 0, headersTimeoutMs: 0 })
      // As on node:http, the handler is a 'request' listener like any
      // other: what sits in front of an application (engine.io) takes the
      // listeners off the server and calls them itself
      if (typeof handler === 'function') this.on('request', handler)
      // Header values are latin1 strings, like on node:http
      this._headerParsers = this._headerParsers.map(() => new HeaderParser('latin1'))
      // IncomingMessage keeps the array it is given as its rawHeaders
      this._shareHeads = false
      // 'finish', 'close' and the Readable's own events are ticks of every
      // request: the local transport runs them after each batch
      this._ticksPerRequest = true
      // The type of the async resource of a connection on node:http
      this._scopeType = 'HTTPINCOMINGMESSAGE'
      // protoTargets() of the handler, on the first request
      this._protoTargets = undefined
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
      // What the listeners ask of the transport
      this._compatFeatures = FEATURE_CLIENT_ERROR
      this._setFeatures(this._compatFeatures)
      this.on('newListener', compatNewListener)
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
        // net.Server's option (Node.js 23.1): the port is shared with the
        // servers that listen on it the same way
        if (args[0].reusePort !== undefined) this._reusePort = args[0].reusePort === true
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
          () => {
            // No connection is left. A request still in flight went with
            // its own (closeAllConnections()), and the transport may have
            // stopped before its word of it arrived
            for (const id of Array.from(this._inflight.keys())) this._handleRequestAborted(id)
            this.emit('close')
          },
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
      this._closeAllConnections(this._closing === true)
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

    // What a client sent is no request: like socketOnError() in node:http,
    // 'clientError' listeners get a socket writing raw bytes to the
    // connection, and without one the client gets a 400 (or 431)
    _handleClientError(id, [code, reason]) {
      socketOnError(new RawSocket(this, id), parseError(code, reason))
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
      if (this._drains.size !== 0) this._drains.delete(id)
      const req = this._inflight.get(id)
      if (req === undefined) {
        // The abort overtook the request head on the other stream
        if (id > this._maxStartedId) this._earlyAborts.add(id)
        // Or its response is done, and the rest of the body it did not
        // wait for will not come: node:http tells nobody, and the request
        // is no longer kept for its end
        else this._dropRequest(id)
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

    // A tick for each, and not one for all those of a batch: a tick runs
    // in the async context it was queued in, which is that of its request
    // (AsyncLocalStorage)
    _compatClose(res) {
      process.nextTick(emitCloseNT, res)
    }

    _compatDefer(callback) {
      process.nextTick(callback)
    }

    // An 'upgrade' or 'connect' request: its connection comes with it,
    // and no response. Like onParserExecuteCommon() in node:http.
    _compatUpgrade(id, event) {
      const socket = new UpgradedSocket(this, id)
      const taken = this._rawTake(id, socket)
      if (taken === null) return
      socket[kRawPeer] = taken
      const req = new IncomingMessage(this)
      req[kRequestId] = id
      req.httpVersionMajor = 1
      req.httpVersionMinor = event.isHttp10 ? 0 : 1
      req.httpVersion = event.isHttp10 ? '1.0' : '1.1'
      req.joinDuplicateHeaders = this.joinDuplicateHeaders
      req.url = event.url
      req.method = event.method
      req.upgrade = true
      const raw = event.rawHeaders
      let n = raw.length
      if (this.maxHeadersCount > 0 && n > this.maxHeadersCount * 2) n = this.maxHeadersCount * 2
      req._addHeaderLines(raw, n)
      req.socket = socket
      req.complete = true
      req.push(null)
      const name = req.method === 'CONNECT' ? 'connect' : 'upgrade'
      if (this.listenerCount(name) === 0) {
        // The listener left since the request arrived
        socket.destroy()
        return
      }
      this.emit(name, req, socket, taken.head)
    }

    _handleRequestStart(id, event) {
      if ((event.special & SPECIAL_UPGRADE) !== 0) return this._compatUpgrade(id, event)
      // close() was called before this request was read here. Unless the
      // transport took it after that, on a connection that had a response
      // under way, it was on its way when close() destroyed its
      // connection on node:http: no handler, no answer (status 0 resets
      // the connection). HTTP/2 and HTTP/3 streams finish.
      if (this._closing === true && (event.special & SPECIAL_AFTER_CLOSE) === 0 && !event.isH2 && !event.isH3) {
        this._queueHeadersEvent(id, 0, [], false)
        return
      }
      if (this._protoTargets === undefined) this._protoTargets = protoTargets(this._handler)
      const targets = this._protoTargets
      const req = targets === null ? new IncomingMessage(this) : Reflect.construct(IncomingMessage, [this], targets.req)
      req[kRequestId] = id
      req[kBatchGeneration] = this._batchGeneration
      this._batchOpen++
      if (event.isH3) {
        req.httpVersionMajor = 3
        req.httpVersionMinor = 0
        req.httpVersion = '3.0'
      } else if (event.isH2) {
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
      if (req.httpVersionMajor >= 2) res._connectionHeaders = false
      if (event.session !== 0) {
        const session = this._sessions.get(event.session)
        req.stream = res.stream = new Http2Stream(session, req, res)
        res.once('finish', () => session._refreshTimeout())
      }
      if (this._compatLenient) res._lenientHeaders = true
      if (this._compatUniqueHeaders !== null) res[kUniqueHeaders] = this._compatUniqueHeaders

      if (onRequestStartChannel.hasSubscribers) {
        onRequestStartChannel.publish({ request: req, response: res, socket: req.socket, server: this })
      }

      // Requests node:http's parser rejects, which hyper accepts (HTTP/2
      // takes any method)
      if (req.httpVersionMajor < 2 && !knownMethods.has(req.method)) {
        this._compatClientError(req, res, parseError('HPE_INVALID_METHOD', 'Invalid method encountered'))
        return
      }
      if (
        (event.special & SPECIAL_OVERFLOW) !== 0 ||
        (this._maxHeaderSize > 0 && headSize(req) > this._maxHeaderSize)
      ) {
        this._compatClientError(req, res, parseError('HPE_HEADER_OVERFLOW', 'Header overflow'))
        return
      }

      // A CONNECT nobody listens for: node:http closes its connection
      if (req.method === 'CONNECT' && req.httpVersionMajor === 1) {
        req.socket.destroy()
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
        // An Expect header takes the request to 'checkContinue' or
        // 'checkExpectation', or answers it
        if (event.expects !== true || !compatExpect(this, req, res, event.special)) {
          // emit('request'), without its detour for the usual single
          // listener (the handler)
          const listener = this._events.request
          if (typeof listener === 'function') listener.call(this, req, res)
          else if (listener !== undefined) this.emit('request', req, res)
        }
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
        // A Readable keeps chunks until they are read. On the thread
        // transport a small chunk may be a view of a buffer it shares with
        // others, which a copy lets go; a large one is memory of its own.
        const room = req.push(this._stableBodyChunks || body.length >= REQUEST_APART_MIN ? body : Buffer.from(body))
        // What IncomingMessage#_read() records once someone reads, which a
        // body and its end in the same batch would skip.
        if (req.readableFlowing) req._consuming = true
        // Nobody reads it, or not as fast as it comes, and it holds its
        // high water mark: the transport stops reading the body, so that
        // the rest stays with the client, until _read() asks for more.
        // Like node:http, which stops reading the socket then. A request
        // read as it comes never gets here.
        else if (!room && !req[kBodyPaused] && !req.destroyed) {
          req[kBodyPaused] = true
          this._pauseBody(id, true)
        }
      }
    }

    // A listener threw while it was given the request's body
    _dropRequest(id) {
      const req = this._requests.get(id)
      if (req !== undefined && req[kBodyPaused]) resumeBody(req)
      this._requests.delete(id)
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
      // Its end overtook the pause: nothing is left to read
      if (req[kBodyPaused]) resumeBody(req)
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
