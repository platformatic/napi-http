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

// lib/_http_outgoing.js from Node.js, adapted to the batched transport.
// hyper frames the response on the Rust side, so the message never renders
// an HTTP head or chunked framing. Changes from upstream:
// - _storeHeader() collects a flat [name, value, ...] list in _headerList
//   (and keeps _header truthy for headersSent and the libraries that read
//   it) instead of rendering the head;
// - Date, Connection/Keep-Alive, Content-Length and Transfer-Encoding are
//   left to hyper, so chunkedEncoding stays false and there are no chunked
//   framing writes;
// - _send()/_writeRaw() hand the head, the body chunks and the write
//   callbacks to the subclass transport hooks (_transportHead,
//   _transportData, _transportCallback), end() calls _transportEnd();
// - there is no socket to buffer for: output never waits in outputData;
// - addTrailers() also collects the trailers as flat pairs in _trailerList,
//   which the transport sends after the body (HTTP/2, or a chunked
//   HTTP/1.1 body; hyper sends HTTP/1.1 trailers only when the request
//   has TE: trailers).

const EE = require('events')
const Stream = require('stream')
const { debuglog } = require('util')
const {
  checkIsHttpToken,
  checkInvalidHeaderChar,
  codes: {
    ERR_HTTP_BODY_NOT_ALLOWED,
    ERR_HTTP_CONTENT_LENGTH_MISMATCH,
    ERR_HTTP_HEADERS_SENT,
    ERR_HTTP_INVALID_HEADER_VALUE,
    ERR_HTTP_TRAILER_INVALID,
    ERR_INVALID_ARG_TYPE,
    ERR_INVALID_ARG_VALUE,
    ERR_INVALID_CHAR,
    ERR_INVALID_HTTP_TOKEN,
    ERR_METHOD_NOT_IMPLEMENTED,
    ERR_STREAM_ALREADY_FINISHED,
    ERR_STREAM_CANNOT_PIPE,
    ERR_STREAM_DESTROYED,
    ERR_STREAM_NULL_VALUES,
    ERR_STREAM_WRITE_AFTER_END,
  },
  validateString,
} = require('./common.js')

// What the transport can carry of a head (see MAX_HEADER_NAME_LENGTH there)
const { MAX_HEADER_NAME_LENGTH, MAX_RESPONSE_HEADERS, nameTooLong, tooManyHeaders } = require('../lib/batched.js')

let debug = debuglog('http', (fn) => {
  debug = fn
})

const kOutHeaders = Symbol('kOutHeaders')
// The keys of kOutHeaders in the order for-in gives them, while that is
// the order they were added in (null once it may not be: see setHeader).
// Walking the keys of an object without a prototype costs more than
// filling it.
const kOutOrder = Symbol('kOutOrder')
const kNeedDrain = Symbol('kNeedDrain')
const kCorked = Symbol('corked')
const kSocket = Symbol('kSocket')
const kUniqueHeaders = Symbol('kUniqueHeaders')
// name.toLowerCase(), remembered: a response is given the same few names
// over and over, and the string kept for one is the key V8 already knows
// (a fresh lowercase string is looked up anew for every header it names)
const { lowerCaseName, RESPONSE_WINDOW } = require('../lib/batched.js')
const kBytesWritten = Symbol('kBytesWritten')
// _contentLength, and the string end() got whose bytes were not counted
// yet, with its encoding (see the _contentLength accessor)
const kContentLength = Symbol('kContentLength')
const kUncounted = Symbol('kUncounted')
const kUncountedEncoding = Symbol('kUncountedEncoding')
const kErrored = Symbol('errored')
const kWritableFinished = Symbol('kWritableFinished')
const kEndCallbacks = Symbol('kEndCallbacks')
const kFlushError = Symbol('kFlushError')
const kHighWaterMark = Symbol('kHighWaterMark')
const kRejectNonStandardBodyWrites = Symbol('kRejectNonStandardBodyWrites')

const nop = () => {}

const RE_CONN_CLOSE = /(?:^|\W)close(?:$|\W)/i

// isCookieField performs a case-insensitive comparison of a provided string
// against the word "cookie." As of V8 6.6 this is faster than handrolling or
// using a case-insensitive RegExp.
function isCookieField(s) {
  return s.length === 6 && s.toLowerCase() === 'cookie'
}

function isUint8Array(value) {
  return value instanceof Uint8Array
}

function OutgoingMessage(options) {
  Stream.call(this)

  // Kept for code that inspects them; output is never buffered here
  this.outputData = []
  this.outputSize = 0

  this.writable = true
  this.destroyed = false

  this._last = false
  this.chunkedEncoding = false
  this.shouldKeepAlive = true
  this.maxRequestsOnConnectionReached = false
  this._defaultKeepAlive = true
  this.useChunkedEncodingByDefault = true
  this.sendDate = false
  this._removedConnection = false
  this._removedContLen = false
  this._removedTE = false

  this.strictContentLength = false
  this[kBytesWritten] = 0
  this[kContentLength] = null
  this[kUncounted] = null
  this[kUncountedEncoding] = null
  this._hasBody = true
  this._trailer = ''
  this._trailerList = null
  this[kNeedDrain] = false

  this.finished = false
  this._headerSent = false
  this[kCorked] = 0
  this._closed = false

  this[kSocket] = null
  this._header = null
  this._headerList = null
  this[kOutHeaders] = null
  this[kOutOrder] = null

  this._keepAliveTimeout = 0

  this._onPendingData = nop

  this[kErrored] = null
  this[kWritableFinished] = false
  this[kEndCallbacks] = null
  this[kFlushError] = null
  this[kHighWaterMark] = options?.highWaterMark ?? Stream.getDefaultHighWaterMark?.(false) ?? 16 * 1024
  // Back-pressure (see Server._wrote in batched.js): the bytes written
  // that are not known to be sent, and how many of them a mark is out for
  this._buffered = 0
  this._marked = 0
  this[kRejectNonStandardBodyWrites] = options?.rejectNonStandardBodyWrites ?? false
}
Object.setPrototypeOf(OutgoingMessage.prototype, Stream.prototype)
Object.setPrototypeOf(OutgoingMessage, Stream)

// Upstream counts the bytes of the string end() is given, to render
// Content-Length. Here hyper writes that header from the body it gets, so
// the count is only what _contentLength says to whoever reads it: it is
// made then. Counting costs about as much as writing the string does.
Object.defineProperty(OutgoingMessage.prototype, '_contentLength', {
  __proto__: null,
  configurable: true,
  enumerable: true,
  get() {
    const uncounted = this[kUncounted]
    if (uncounted !== null) {
      this[kUncounted] = null
      this[kContentLength] = Buffer.byteLength(uncounted, this[kUncountedEncoding])
    }
    return this[kContentLength]
  },
  set(value) {
    this[kUncounted] = null
    this[kContentLength] = value
  },
})

// The insecureHTTPParser / httpValidation: 'relaxed' server options
OutgoingMessage.prototype._isLenientHeaderValidation = function () {
  return this._lenientHeaders === true
}

Object.defineProperty(OutgoingMessage.prototype, 'errored', {
  __proto__: null,
  get() {
    return this[kErrored]
  },
})

Object.defineProperty(OutgoingMessage.prototype, 'closed', {
  __proto__: null,
  get() {
    return this._closed
  },
})

Object.defineProperty(OutgoingMessage.prototype, 'writableFinished', {
  __proto__: null,
  get() {
    return this[kWritableFinished]
  },
})

Object.defineProperty(OutgoingMessage.prototype, 'writableObjectMode', {
  __proto__: null,
  get() {
    return false
  },
})

// What the transport has no room for yet: it takes RESPONSE_WINDOW of a
// response as it comes (Server._wrote in batched.js), like the kernel
// takes what fits a socket's send buffer and node:http does not count
Object.defineProperty(OutgoingMessage.prototype, 'writableLength', {
  __proto__: null,
  get() {
    return this._buffered > RESPONSE_WINDOW ? this._buffered - RESPONSE_WINDOW : 0
  },
})

Object.defineProperty(OutgoingMessage.prototype, 'writableHighWaterMark', {
  __proto__: null,
  get() {
    return this[kHighWaterMark]
  },
})

Object.defineProperty(OutgoingMessage.prototype, 'writableCorked', {
  __proto__: null,
  get() {
    return this[kCorked]
  },
})

Object.defineProperty(OutgoingMessage.prototype, 'connection', {
  __proto__: null,
  get: function () {
    return this.socket
  },
  set: function (val) {
    this.socket = val
  },
})

// Subclasses may create the socket lazily through _lazySocket()
Object.defineProperty(OutgoingMessage.prototype, 'socket', {
  __proto__: null,
  get: function () {
    return this[kSocket] ?? this._lazySocket()
  },
  set: function (val) {
    this[kSocket] = val
  },
})

OutgoingMessage.prototype._lazySocket = function _lazySocket() {
  return null
}

OutgoingMessage.prototype._renderHeaders = function _renderHeaders() {
  if (this._header) {
    throw new ERR_HTTP_HEADERS_SENT('render')
  }

  const headersMap = this[kOutHeaders]
  const headers = {}

  if (headersMap !== null) {
    const keys = Object.keys(headersMap)
    // Retain for(;;) loop for performance reasons
    // Refs: https://github.com/nodejs/node/pull/30958
    for (let i = 0, l = keys.length; i < l; i++) {
      const key = keys[i]
      headers[headersMap[key][0]] = headersMap[key][1]
    }
  }
  return headers
}

// Writes are batched per event loop turn anyway: corking only has to be
// counted
OutgoingMessage.prototype.cork = function cork() {
  this[kCorked]++
}

OutgoingMessage.prototype.uncork = function uncork() {
  if (this[kCorked] > 0) this[kCorked]--
}

OutgoingMessage.prototype.setTimeout = function setTimeout(msecs, callback) {
  if (callback) {
    this.on('timeout', callback)
  }
  this.socket?.setTimeout(msecs)
  return this
}

// It's possible that the socket will be destroyed, and removed from
// any messages, before ever calling this.  In that case, just skip
// it, since something else is destroying this connection anyway.
OutgoingMessage.prototype.destroy = function destroy(error) {
  if (this.destroyed) {
    return this
  }
  this.destroyed = true

  this[kErrored] = error
  this._transportAbort(error)
  // Like node:http, the socket goes with the response: on-finished and
  // others listen for its 'error' and 'close'. The socket closes the
  // response before it emits its own 'close'.
  const socket = this.socket
  if (socket && !socket.destroyed) socket.destroy(error)
  process.nextTick(emitDestroyNT, this)

  return this
}

function emitDestroyNT(self) {
  if (!self._closed) {
    self._closed = true
    self.emit('close')
  }
}

// Transport hooks, implemented by ServerResponse
OutgoingMessage.prototype._transportHead = function _transportHead() {
  throw new ERR_METHOD_NOT_IMPLEMENTED('_transportHead()')
}
OutgoingMessage.prototype._transportData = function _transportData(data) {
  throw new ERR_METHOD_NOT_IMPLEMENTED('_transportData()')
}
// Whether _transportData() takes a string in `encoding` as it is, to write
// its bytes where they go. Otherwise it gets them in a Buffer.
OutgoingMessage.prototype._transportTakesString = function _transportTakesString() {
  return false
}
OutgoingMessage.prototype._transportCallback = function _transportCallback(callback) {
  process.nextTick(callback)
}
OutgoingMessage.prototype._transportEnd = function _transportEnd() {}
// write() gave the transport as many bytes or chars as the argument says.
// Returns whether write() returns true: false when too much is on its way
// out, and then _drained() is called once it went.
OutgoingMessage.prototype._transportWrote = function _transportWrote() {
  return true
}
OutgoingMessage.prototype._drained = function _drained() {
  if (this[kNeedDrain] && !this.finished && !this.destroyed) {
    this[kNeedDrain] = false
    this.emit('drain')
  }
}
// The response ends short of what its head promised (in place of
// _transportEnd)
OutgoingMessage.prototype._transportCutShort = function _transportCutShort() {
  this._transportEnd()
}
OutgoingMessage.prototype._transportAbort = function _transportAbort(error) {}

// This abstract either writing directly to the socket or buffering it.
OutgoingMessage.prototype._send = function _send(data, encoding, callback, byteLength) {
  // The head is handed to the transport with the first body chunk (or the
  // end of the response), like the "shameful hack" upstream that puts both
  // on the same packet
  if (!this._headerSent && this._header !== null) {
    this._transportHead()
    this._headerSent = true
  }
  return this._writeRaw(data, encoding, callback, byteLength)
}

OutgoingMessage.prototype._writeRaw = _writeRaw
function _writeRaw(data, encoding, callback, size) {
  if (this.destroyed) {
    // The response was destroyed. If we're still trying to write to it,
    // then we haven't gotten the 'close' event yet.
    return false
  }

  if (typeof encoding === 'function') {
    callback = encoding
    encoding = null
  }

  if (data.length !== 0) {
    this._transportData(
      typeof data === 'string' && !this._transportTakesString(encoding) ? Buffer.from(data, encoding || 'utf8') : data,
    )
  }
  if (typeof callback === 'function') {
    this._transportCallback(callback)
  }
  return true
}

OutgoingMessage.prototype._storeHeader = _storeHeader
function _storeHeader(firstLine, headers) {
  // firstLine in the case of response is: 'HTTP/1.1 200 OK\r\n'
  const state = {
    connection: false,
    contLen: false,
    te: false,
    date: false,
    expect: false,
    trailer: false,
    list: [],
  }
  const lenient = this._isLenientHeaderValidation()

  if (headers) {
    if (headers === this[kOutHeaders]) {
      const order = this[kOutOrder]
      if (order !== null) {
        for (let i = 0; i < order.length; i++) {
          const entry = headers[order[i]]
          processHeader(this, state, entry[0], entry[1], false, lenient)
        }
      } else {
        for (const key in headers) {
          const entry = headers[key]
          processHeader(this, state, entry[0], entry[1], false, lenient)
        }
      }
    } else if (Array.isArray(headers)) {
      if (headers.length && Array.isArray(headers[0])) {
        for (let i = 0; i < headers.length; i++) {
          const entry = headers[i]
          processHeader(this, state, entry[0], entry[1], true, lenient)
        }
      } else {
        if (headers.length % 2 !== 0) {
          throw new ERR_INVALID_ARG_VALUE('headers', headers)
        }

        for (let n = 0; n < headers.length; n += 2) {
          processHeader(this, state, headers[n + 0], headers[n + 1], true, lenient)
        }
      }
    } else {
      for (const key in headers) {
        if (Object.hasOwn(headers, key)) {
          processHeader(this, state, key, headers[key], true, lenient)
        }
      }
    }
  }

  // A message with a socket of its own and no server behind it
  if (this._standalone === true) {
    renderHeader(this, firstLine, state)
    return
  }

  // keep-alive logic, like upstream. Connection headers are not allowed in
  // HTTP/2 (_connectionHeaders is false there)
  if (this._removedConnection) {
    // shouldKeepAlive is generally true for HTTP/1.1. In that common case,
    // even if the connection header isn't sent, we still persist by default.
    this._last = !this.shouldKeepAlive
  } else if (!state.connection && this._connectionHeaders !== false) {
    if (this.shouldKeepAlive && this.maxRequestsOnConnectionReached) {
      state.list.push('Connection', 'close')
    } else if (this.shouldKeepAlive) {
      state.list.push('Connection', 'keep-alive')
      if (this._keepAliveTimeout && this._defaultKeepAlive) {
        const max = ~~this._maxRequestsPerSocket
        state.list.push(
          'Keep-Alive',
          `timeout=${Math.floor(this._keepAliveTimeout / 1000)}` + (max > 0 ? `, max=${max}` : ''),
        )
      }
    } else {
      this._last = true
      state.list.push('Connection', 'close')
    }
  }

  // More than the transport carries (and than hyper sends): refused here,
  // before the head counts as written, for the caller of writeHead(),
  // write() or end() to hear of it
  if (state.list.length > MAX_RESPONSE_HEADERS * 2) throw tooManyHeaders(state.list.length >> 1)

  this._header = firstLine
  this._headerList = state.list
  this._headerSent = false

  // Wait until the first body chunk, or close(), is sent to flush,
  // UNLESS we're sending Expect: 100-continue.
  if (state.expect) this._send('')
}

// Whether the message was built by hand, with no server to send it: it
// then writes itself to its socket, like upstream (see renderHeader, and
// the transport hooks of such a ServerResponse in server.js)
OutgoingMessage.prototype._standalone = false

const RE_TE_CHUNKED = /(?:^|\W)chunked(?:$|\W)/i

// The rest of upstream's _storeHeader(), for a standalone message: here
// there is no hyper to add the Date header, pick between Content-Length
// and chunked, and frame the body. _header becomes the whole head.
function renderHeader(self, firstLine, state) {
  const list = state.list
  let header = firstLine
  for (let i = 0; i < list.length; i += 2) {
    header += list[i] + ': ' + list[i + 1] + '\r\n'
    if (state.te && RE_TE_CHUNKED.test(list[i + 1]) && lowerOutgoingHeaderName(list[i]) === 'transfer-encoding') {
      self.chunkedEncoding = true
    }
  }

  // Date header
  if (self.sendDate && !state.date) {
    header += 'Date: ' + new Date().toUTCString() + '\r\n'
  }

  // Force the connection to close when the response is a 204 No Content or
  // a 304 Not Modified and the user has set a "Transfer-Encoding: chunked"
  // header.
  if (self.chunkedEncoding && (self.statusCode === 204 || self.statusCode === 304)) {
    self.chunkedEncoding = false
    self.shouldKeepAlive = false
  }

  // keep-alive logic
  if (self._removedConnection) {
    self._last = !self.shouldKeepAlive
  } else if (!state.connection) {
    const shouldSendKeepAlive =
      self.shouldKeepAlive && (state.contLen || self.useChunkedEncodingByDefault || self.agent)
    if (shouldSendKeepAlive && self.maxRequestsOnConnectionReached) {
      header += 'Connection: close\r\n'
    } else if (shouldSendKeepAlive) {
      header += 'Connection: keep-alive\r\n'
      if (self._keepAliveTimeout && self._defaultKeepAlive) {
        const max = ~~self._maxRequestsPerSocket
        header +=
          `Keep-Alive: timeout=${Math.floor(self._keepAliveTimeout / 1000)}` + (max > 0 ? `, max=${max}` : '') + '\r\n'
      }
    } else {
      self._last = true
      header += 'Connection: close\r\n'
    }
  }

  if (!state.contLen && !state.te) {
    if (!self._hasBody) {
      // Make sure we don't end the 0\r\n\r\n at the end of the message.
      self.chunkedEncoding = false
    } else if (!self.useChunkedEncodingByDefault) {
      self._last = true
    } else if (!state.trailer && !self._removedContLen && typeof self._contentLength === 'number') {
      header += 'Content-Length: ' + self._contentLength + '\r\n'
    } else if (!self._removedTE) {
      header += 'Transfer-Encoding: chunked\r\n'
      self.chunkedEncoding = true
    } else {
      // Both Content-Length and Transfer-Encoding were removed: the body is
      // all data until the connection is closed
      self._last = true
    }
  }

  // A message that is not chunked cannot have trailers
  if (self.chunkedEncoding !== true && state.trailer) {
    throw new ERR_HTTP_TRAILER_INVALID()
  }

  self._header = header + '\r\n'
  self._headerList = list
  self._headerSent = false

  if (state.expect) self._send('')
}

function processHeader(self, state, key, value, validate, lenient) {
  if (validate) validateHeaderName(key)

  if (Array.isArray(value)) {
    if (
      (value.length < 2 || !isCookieField(key)) &&
      (!self[kUniqueHeaders] || !self[kUniqueHeaders].has(key.toLowerCase()))
    ) {
      // Retain for(;;) loop for performance reasons
      // Refs: https://github.com/nodejs/node/pull/30958
      for (let i = 0; i < value.length; i++) storeHeader(self, state, key, value[i], validate, lenient)
      return
    }
    value = value.join('; ')
  }
  storeHeader(self, state, key, value, validate, lenient)
}

function storeHeader(self, state, key, value, validate, lenient) {
  if (validate) validateHeaderValue(key, value, lenient)
  state.list.push(key, typeof value === 'string' ? value : String(value))
  matchHeader(self, state, key, value)
}

function lowerOutgoingHeaderName(field) {
  switch (field) {
    case 'Connection':
    case 'connection':
      return 'connection'
    case 'Content-Length':
    case 'content-length':
      return 'content-length'
    case 'Transfer-Encoding':
    case 'transfer-encoding':
      return 'transfer-encoding'
    case 'Date':
    case 'date':
      return 'date'
    case 'Expect':
    case 'expect':
      return 'expect'
    case 'Trailer':
    case 'trailer':
      return 'trailer'
    case 'Keep-Alive':
    case 'keep-alive':
      return 'keep-alive'
    default:
      return lowerCaseName(field)
  }
}

function matchHeader(self, state, field, value) {
  if (field.length < 4 || field.length > 17) return
  field = lowerOutgoingHeaderName(field)
  switch (field) {
    case 'connection':
      state.connection = true
      self._removedConnection = false
      if (RE_CONN_CLOSE.test(value)) self._last = true
      else self.shouldKeepAlive = true
      break
    case 'transfer-encoding':
      // hyper does the chunked framing
      state.te = true
      self._removedTE = false
      break
    case 'content-length':
      state.contLen = true
      self._contentLength = +value
      self._removedContLen = false
      break
    case 'date':
    case 'expect':
    case 'trailer':
      state[field] = true
      break
    case 'keep-alive':
      self._defaultKeepAlive = false
      break
  }
}

function validateHeaderName(name, label) {
  if (typeof name !== 'string' || !name || !checkIsHttpToken(name)) {
    throw new ERR_INVALID_HTTP_TOKEN(label || 'Header name', name)
  }
  // Not on node:http, which writes a name of any length: the transport
  // has 16 bits for it, and refuses it here instead of sending part of it
  if (name.length > MAX_HEADER_NAME_LENGTH) throw nameTooLong(name.length)
}

function validateHeaderValue(name, value, lenient) {
  if (value === undefined) {
    throw new ERR_HTTP_INVALID_HEADER_VALUE(value, name)
  }
  if (checkInvalidHeaderChar(value, lenient)) {
    debug('Header "%s" contains invalid characters', name)
    throw new ERR_INVALID_CHAR('header content', name)
  }
}

function parseUniqueHeadersOption(headers) {
  if (!Array.isArray(headers)) {
    return null
  }

  const unique = new Set()
  const l = headers.length
  for (let i = 0; i < l; i++) {
    unique.add(headers[i].toLowerCase())
  }

  return unique
}

OutgoingMessage.prototype.setHeader = function setHeader(name, value) {
  if (this._header) {
    throw new ERR_HTTP_HEADERS_SENT('set')
  }
  validateHeaderName(name)
  if (value === undefined) {
    throw new ERR_HTTP_INVALID_HEADER_VALUE(value, name)
  }
  if (checkInvalidHeaderChar(value, this._isLenientHeaderValidation())) {
    debug('Header "%s" contains invalid characters', name)
    throw new ERR_INVALID_CHAR('header content', name)
  }

  const lower = lowerCaseName(name)
  let headers = this[kOutHeaders]
  if (headers === null) {
    this[kOutHeaders] = headers = { __proto__: null }
    this[kOutOrder] = []
  }
  const order = this[kOutOrder]
  if (order !== null) {
    // A name that is a number comes before the others, whenever it is added
    const first = lower.charCodeAt(0)
    if (first >= 48 && first <= 57) this[kOutOrder] = null
    else if (headers[lower] === undefined) order.push(lower)
  }

  headers[lower] = [name, value]
  return this
}

OutgoingMessage.prototype.setHeaders = function setHeaders(headers) {
  if (this._header) {
    throw new ERR_HTTP_HEADERS_SENT('set')
  }

  if (!headers || Array.isArray(headers) || typeof headers.keys !== 'function' || typeof headers.get !== 'function') {
    throw new ERR_INVALID_ARG_TYPE('headers', ['Headers', 'Map'], headers)
  }

  // Headers object joins multiple cookies with a comma when using
  // the getter to retrieve the value,
  // unless iterating over the headers directly.
  // We also cannot safely split by comma.
  // To avoid setHeader overwriting the previous value we push
  // set-cookie values in array and set them all at once.
  let cookies = null

  for (const { 0: key, 1: value } of headers) {
    if (key === 'set-cookie') {
      if (Array.isArray(value)) {
        cookies ??= []
        cookies.push(...value)
      } else {
        cookies ??= []
        cookies.push(value)
      }
      continue
    }
    this.setHeader(key, value)
  }
  if (cookies != null) {
    this.setHeader('set-cookie', cookies)
  }

  return this
}

OutgoingMessage.prototype.appendHeader = function appendHeader(name, value) {
  if (this._header) {
    throw new ERR_HTTP_HEADERS_SENT('append')
  }
  validateHeaderName(name)
  if (value === undefined) {
    throw new ERR_HTTP_INVALID_HEADER_VALUE(value, name)
  }
  if (checkInvalidHeaderChar(value, this._isLenientHeaderValidation())) {
    debug('Header "%s" contains invalid characters', name)
    throw new ERR_INVALID_CHAR('header content', name)
  }

  const field = lowerCaseName(name)
  const headers = this[kOutHeaders]
  if (headers === null || !headers[field]) {
    return this.setHeader(name, value)
  }

  // Prepare the field for appending, if required
  if (!Array.isArray(headers[field][1])) {
    headers[field][1] = [headers[field][1]]
  }

  const existingValues = headers[field][1]
  if (Array.isArray(value)) {
    for (let i = 0, length = value.length; i < length; i++) {
      existingValues.push(value[i])
    }
  } else {
    existingValues.push(value)
  }

  return this
}

OutgoingMessage.prototype.getHeader = function getHeader(name) {
  validateString(name, 'name')

  const headers = this[kOutHeaders]
  if (headers === null) return

  const entry = headers[lowerCaseName(name)]
  return entry?.[1]
}

// Returns an array of the names of the current outgoing headers.
OutgoingMessage.prototype.getHeaderNames = function getHeaderNames() {
  return this[kOutHeaders] !== null ? Object.keys(this[kOutHeaders]) : []
}

// Returns an array of the names of the current outgoing raw headers.
OutgoingMessage.prototype.getRawHeaderNames = function getRawHeaderNames() {
  const headersMap = this[kOutHeaders]
  if (headersMap === null) return []

  const values = Object.values(headersMap)
  const headers = Array(values.length)
  // Retain for(;;) loop for performance reasons
  // Refs: https://github.com/nodejs/node/pull/30958
  for (let i = 0, l = values.length; i < l; i++) {
    headers[i] = values[i][0]
  }

  return headers
}

// Returns a shallow copy of the current outgoing headers.
OutgoingMessage.prototype.getHeaders = function getHeaders() {
  const headers = this[kOutHeaders]
  const ret = { __proto__: null }
  if (headers) {
    const keys = Object.keys(headers)
    // Retain for(;;) loop for performance reasons
    // Refs: https://github.com/nodejs/node/pull/30958
    for (let i = 0; i < keys.length; ++i) {
      const key = keys[i]
      const val = headers[key][1]
      ret[key] = val
    }
  }
  return ret
}

OutgoingMessage.prototype.hasHeader = function hasHeader(name) {
  validateString(name, 'name')
  return this[kOutHeaders] !== null && !!this[kOutHeaders][lowerCaseName(name)]
}

OutgoingMessage.prototype.removeHeader = function removeHeader(name) {
  validateString(name, 'name')

  if (this._header) {
    throw new ERR_HTTP_HEADERS_SENT('remove')
  }

  const key = lowerCaseName(name)

  switch (key) {
    case 'connection':
      this._removedConnection = true
      break
    case 'content-length':
      this._removedContLen = true
      break
    case 'transfer-encoding':
      this._removedTE = true
      break
    case 'date':
      this.sendDate = false
      break
  }

  if (this[kOutHeaders] !== null) {
    // Set again, it comes after the others
    this[kOutOrder] = null
    delete this[kOutHeaders][key]
  }
}

OutgoingMessage.prototype._implicitHeader = function _implicitHeader() {
  throw new ERR_METHOD_NOT_IMPLEMENTED('_implicitHeader()')
}

Object.defineProperty(OutgoingMessage.prototype, 'headersSent', {
  __proto__: null,
  configurable: true,
  enumerable: true,
  get: function () {
    return !!this._header
  },
})

Object.defineProperty(OutgoingMessage.prototype, 'writableEnded', {
  __proto__: null,
  get: function () {
    return this.finished
  },
})

Object.defineProperty(OutgoingMessage.prototype, 'writableNeedDrain', {
  __proto__: null,
  get: function () {
    return !this.destroyed && !this.finished && this[kNeedDrain]
  },
})

OutgoingMessage.prototype.write = function write(chunk, encoding, callback) {
  if (typeof encoding === 'function') {
    callback = encoding
    encoding = null
  }

  const ret = write_(this, chunk, encoding, callback, false)
  if (!ret) this[kNeedDrain] = true
  return ret
}

function onError(msg, err, callback) {
  if (msg.destroyed) {
    return
  }

  process.nextTick(emitErrorNt, msg, err, callback)
}

function emitErrorNt(msg, err, callback) {
  callback(err)
  if (typeof msg.emit === 'function' && !msg.destroyed) {
    msg.emit('error', err)
  }
}

function strictContentLength(msg) {
  return (
    msg.strictContentLength &&
    msg._contentLength != null &&
    msg._hasBody &&
    !msg._removedContLen &&
    !msg.chunkedEncoding &&
    !msg.hasHeader('transfer-encoding')
  )
}

function write_(msg, chunk, encoding, callback, fromEnd) {
  if (typeof callback !== 'function') callback = nop

  if (chunk === null) {
    throw new ERR_STREAM_NULL_VALUES()
  } else if (typeof chunk !== 'string' && !isUint8Array(chunk)) {
    throw new ERR_INVALID_ARG_TYPE('chunk', ['string', 'Buffer', 'Uint8Array'], chunk)
  }

  let err
  if (msg.finished) {
    err = new ERR_STREAM_WRITE_AFTER_END()
  } else if (msg.destroyed) {
    err = new ERR_STREAM_DESTROYED('write')
  }

  if (err) {
    if (!msg.destroyed) {
      onError(msg, err, callback)
    } else {
      process.nextTick(callback, err)
    }
    return false
  }

  let len

  if (msg.strictContentLength) {
    len ??= typeof chunk === 'string' ? Buffer.byteLength(chunk, encoding) : chunk.byteLength

    if (
      strictContentLength(msg) &&
      (fromEnd ? msg[kBytesWritten] + len !== msg._contentLength : msg[kBytesWritten] + len > msg._contentLength)
    ) {
      throw new ERR_HTTP_CONTENT_LENGTH_MISMATCH(len + msg[kBytesWritten], msg._contentLength)
    }

    msg[kBytesWritten] += len
  }

  if (!msg._header) {
    if (fromEnd) {
      len ??= typeof chunk === 'string' ? Buffer.byteLength(chunk, encoding) : chunk.byteLength
      msg._contentLength = len
    }
    msg._implicitHeader()
  }

  if (!msg._hasBody) {
    if (msg[kRejectNonStandardBodyWrites]) {
      throw new ERR_HTTP_BODY_NOT_ALLOWED()
    } else {
      debug('This type of response MUST NOT have a body. ' + 'Ignoring write() calls.')
      process.nextTick(callback)
      return true
    }
  }

  const ret = msg._send(chunk, encoding, callback, len)

  debug('write ret = ' + ret)
  // The chunk of end() is not waited for
  if (ret && !fromEnd) return msg._transportWrote(chunk.length)
  return ret
}

// If this last write can be delivered immediately as the final chunk, this
// prepares to do so, and then returns true. If not, it returns false and
// a separate _send call and tick will be required to finish up.
function maybePrepareFinalChunk(msg, chunk, encoding) {
  if (typeof chunk !== 'string' && !isUint8Array(chunk)) return false

  if (msg.destroyed || msg.strictContentLength) return false

  if (!msg._header) {
    if (typeof chunk === 'string') {
      // Counted when _contentLength is read
      msg[kUncounted] = chunk
      msg[kUncountedEncoding] = encoding
    } else {
      msg._contentLength = chunk.byteLength
    }
    msg._implicitHeader()
  }

  return !!msg._header && msg._hasBody && !msg.chunkedEncoding
}

OutgoingMessage.prototype.addTrailers = function addTrailers(headers) {
  if (this.finished) {
    throw new ERR_HTTP_HEADERS_SENT('set trailing')
  }

  this._trailer = ''
  this._trailerList = []
  const keys = Object.keys(headers)
  const isArray = Array.isArray(headers)
  // Retain for(;;) loop for performance reasons
  // Refs: https://github.com/nodejs/node/pull/30958
  for (let i = 0, l = keys.length; i < l; i++) {
    let field, value
    const key = keys[i]
    if (isArray) {
      field = headers[key][0]
      value = headers[key][1]
    } else {
      field = key
      value = headers[key]
    }
    validateHeaderName(field, 'Trailer name')

    // Check if the field must be sent several times
    const isArrayValue = Array.isArray(value)
    const lenient = this._isLenientHeaderValidation()
    if (isArrayValue && value.length > 1 && (!this[kUniqueHeaders] || !this[kUniqueHeaders].has(field.toLowerCase()))) {
      for (let j = 0, l = value.length; j < l; j++) {
        if (checkInvalidHeaderChar(value[j], lenient)) {
          debug('Trailer "%s"[%d] contains invalid characters', field, j)
          throw new ERR_INVALID_CHAR('trailer content', field)
        }
        this._trailer += field + ': ' + value[j] + '\r\n'
        this._trailerList.push(field, String(value[j]))
      }
    } else {
      if (isArrayValue) {
        value = value.join('; ')
      }

      if (checkInvalidHeaderChar(value, lenient)) {
        debug('Trailer "%s" contains invalid characters', field)
        throw new ERR_INVALID_CHAR('trailer content', field)
      }
      this._trailer += field + ': ' + value + '\r\n'
      this._trailerList.push(field, String(value))
    }
  }
  // As for a head (see _storeHeader)
  if (this._trailerList.length > MAX_RESPONSE_HEADERS * 2) {
    const count = this._trailerList.length >> 1
    this._trailer = ''
    this._trailerList = null
    throw tooManyHeaders(count)
  }
}

// Deliver end() callbacks, mirroring Writable: null on successful finish,
// otherwise the error that prevented all data from being flushed.
function flushEndCallbacks(msg, err) {
  const callbacks = msg[kEndCallbacks]
  if (callbacks === null) return
  msg[kEndCallbacks] = null
  for (let i = 0; i < callbacks.length; i++) callbacks[i](err)
}

function getEndCallbackError(msg) {
  return msg[kErrored] ?? new ERR_STREAM_DESTROYED('end')
}

function queueEndCallback(msg, callback) {
  if (msg[kWritableFinished]) {
    callback(new ERR_STREAM_ALREADY_FINISHED('end'))
    return
  }
  if (msg[kFlushError] !== null) {
    process.nextTick(callback, msg[kFlushError])
    return
  }
  msg[kEndCallbacks] ??= []
  msg[kEndCallbacks].push(callback)
}

function onFinish(outmsg, err) {
  if (err || outmsg[kErrored]) {
    outmsg[kFlushError] = err ?? getEndCallbackError(outmsg)
    flushEndCallbacks(outmsg, outmsg[kFlushError])
    return
  }

  // end() callbacks run after the 'finish' listeners added before end(),
  // like the once('finish') listener of released node:http versions
  outmsg[kWritableFinished] = true
  outmsg.emit('finish')
  flushEndCallbacks(outmsg, null)
  outmsg._afterFinish()
}

OutgoingMessage.prototype._afterFinish = function _afterFinish() {}

OutgoingMessage.prototype.end = function end(chunk, encoding, callback) {
  if (typeof chunk === 'function') {
    callback = chunk
    chunk = null
    encoding = null
  } else if (typeof encoding === 'function') {
    callback = encoding
    encoding = null
  }

  let finishCallback = null
  // Nothing went to the transport yet and nothing comes with this call
  const empty = !chunk && !this._headerSent && !this.finished

  if (chunk) {
    if (this.finished) {
      onError(this, new ERR_STREAM_WRITE_AFTER_END(), typeof callback !== 'function' ? nop : callback)
      return this
    }

    if (maybePrepareFinalChunk(this, chunk, encoding)) {
      // If just one final write is required, with nothing to follow, we
      // attach finish to the write to avoid a separate send() & tick step
      // later on - this is purely a performance optimization.
      if (typeof callback === 'function') {
        queueEndCallback(this, callback)
        callback = undefined
      }
      finishCallback = onFinish.bind(undefined, this)
    }

    write_(this, chunk, encoding, finishCallback, true)
  } else if (this.finished) {
    if (typeof callback === 'function') {
      queueEndCallback(this, callback)
    }
    return this
  } else if (!this._header) {
    this._contentLength = 0
    this._implicitHeader()
  }

  if (typeof callback === 'function') queueEndCallback(this, callback)

  if (strictContentLength(this) && this[kBytesWritten] !== this._contentLength) {
    throw new ERR_HTTP_CONTENT_LENGTH_MISMATCH(this[kBytesWritten], this._contentLength)
  }

  if (finishCallback === null) {
    // If we didn't early finish, send the last data and schedule 'finish' now:
    finishCallback = onFinish.bind(undefined, this)
    this._send('', 'latin1', finishCallback)
  }

  this[kCorked] = 0
  this.finished = true
  if (!this.destroyed && this._aborted !== true) {
    // A Content-Length that promises a body, and no body: node:http sends
    // the head and leaves the client waiting on the connection. Here the
    // head goes out as it is and the connection ends shortly after, so the
    // client can tell (hyper alone would answer a complete
    // `content-length: 0`).
    if (empty && this._hasBody && !this.chunkedEncoding && this._contentLength > 0) this._transportCutShort()
    else this._transportEnd()
  }

  debug('outgoing message end.')
  this._finish()

  return this
}

// This function is called once all user data are handed to the transport.
OutgoingMessage.prototype._finish = function _finish() {
  this.emit('prefinish')
}

// Output never waits for a socket, there is nothing to flush
OutgoingMessage.prototype._flush = function _flush() {}

OutgoingMessage.prototype._flushOutput = function _flushOutput(socket) {
  return undefined
}

OutgoingMessage.prototype.flushHeaders = function flushHeaders() {
  if (!this._header) {
    this._implicitHeader()
  }

  // Force-flush the headers.
  this._send('')
}

OutgoingMessage.prototype.pipe = function pipe() {
  // OutgoingMessage should be write-only. Piping from it is disabled.
  this.emit('error', new ERR_STREAM_CANNOT_PIPE())
}

OutgoingMessage.prototype[EE.captureRejectionSymbol] = function (err, event) {
  this.destroy(err)
}

module.exports = {
  kHighWaterMark,
  kNeedDrain,
  kOutHeaders,
  kSocket,
  kUniqueHeaders,
  parseUniqueHeadersOption,
  validateHeaderName,
  validateHeaderValue,
  OutgoingMessage,
}
