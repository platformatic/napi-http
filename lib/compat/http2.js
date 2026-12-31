'use strict'

// EXPERIMENT: what node:http2's compat API (http2.createServer() and
// http2.createSecureServer() with a request handler) shows of HTTP/2
// sessions and streams. hyper speaks HTTP/2; requests and responses are the
// node:http compat objects, with the req.stream/res.stream, req.authority
// and req.scheme of Http2ServerRequest. A session is an HTTP/2 connection:
// the server emits 'session' for it, and close(), destroy() and setTimeout()
// work like on node:http2's Http2Session. Frames, settings, pings and
// pushes are hyper's business and not exposed.

const { EventEmitter } = require('events')

const kId = Symbol('kId')
const kServer = Symbol('kServer')
const kTimer = Symbol('kTimer')
const kTimeout = Symbol('kTimeout')
const kClosedByServer = Symbol('kClosedByServer')
const kNextStreamId = Symbol('kNextStreamId')

const NGHTTP2_NO_ERROR = 0

class Http2Session extends EventEmitter {
  constructor(server, id, encrypted) {
    super()
    this[kId] = id
    this[kServer] = server
    this[kTimer] = null
    this[kTimeout] = 0
    this[kClosedByServer] = false
    // Client-initiated streams have odd ids
    this[kNextStreamId] = 1
    this.closed = false
    this.destroyed = false
    this.connecting = false
    this.encrypted = encrypted
    this.alpnProtocol = encrypted ? 'h2' : 'h2c'
    this.originSet = undefined
    // NGHTTP2_SESSION_SERVER
    this.type = 0
  }

  get pendingSettingsAck() {
    return false
  }

  get localSettings() {
    return {}
  }

  get remoteSettings() {
    return {}
  }

  get state() {
    return {}
  }

  // Like Http2Session#setTimeout(): 'timeout' after msecs without activity
  // (requests starting and responses ending)
  setTimeout(msecs, callback) {
    if (this.destroyed) return
    if (typeof callback === 'function') this.on('timeout', callback)
    this[kTimeout] = msecs
    this._refreshTimeout()
  }

  _refreshTimeout() {
    if (this[kTimer] !== null) {
      clearTimeout(this[kTimer])
      this[kTimer] = null
    }
    if (this[kTimeout] > 0 && !this.destroyed) {
      this[kTimer] = setTimeout(onSessionTimeout, this[kTimeout], this)
      this[kTimer].unref()
    }
  }

  _nextStreamId() {
    const id = this[kNextStreamId]
    this[kNextStreamId] += 2
    return id
  }

  // GOAWAY: in-flight streams finish, then the connection closes
  close(callback) {
    if (this.closed || this.destroyed) return
    this.closed = true
    this[kClosedByServer] = true
    if (typeof callback === 'function') this.once('close', callback)
    this[kServer]._sessionClose(this[kId])
  }

  goaway(code = NGHTTP2_NO_ERROR) {
    this.close()
  }

  destroy(error, code) {
    if (this.destroyed) return
    if (typeof error === 'number') error = undefined
    this.closed = true
    this.destroyed = true
    this[kClosedByServer] = true
    if (error) process.nextTick(() => this.emit('error', error))
    this[kServer]._sessionDestroy(this[kId])
  }

  ping(payload, callback) {
    if (typeof payload === 'function') callback = payload
    if (typeof callback === 'function') process.nextTick(callback, null, 0, Buffer.alloc(8))
    return true
  }

  settings(settings, callback) {
    if (typeof callback === 'function') process.nextTick(callback, null, {}, 0)
  }

  ref() {}

  unref() {}

  // The connection ended (the native session closed): a client that went
  // away first sent its GOAWAY
  _closed() {
    const byServer = this[kClosedByServer]
    this.closed = true
    this.destroyed = true
    if (this[kTimer] !== null) {
      clearTimeout(this[kTimer])
      this[kTimer] = null
    }
    if (!byServer) this.emit('goaway', NGHTTP2_NO_ERROR, 0)
    process.nextTick(emitClose, this)
  }
}

function onSessionTimeout(session) {
  session[kTimer] = null
  if (!session.destroyed) session.emit('timeout')
}

function emitClose(session) {
  session.emit('close')
}

// The Http2Stream of a request: its session and id
class Http2Stream extends EventEmitter {
  constructor(session, req, res) {
    super()
    this.session = session
    this.id = session._nextStreamId()
    this._req = req
    this._res = res
    this.sentHeaders = undefined
    this.sentTrailers = undefined
    this.rstCode = undefined
  }

  get closed() {
    return this._req.destroyed || this._res.finished
  }

  get destroyed() {
    return this._req.destroyed
  }

  get pending() {
    return false
  }

  get headersSent() {
    return this._res.headersSent
  }

  get state() {
    return {}
  }

  get bufferSize() {
    return 0
  }

  setTimeout(msecs, callback) {
    this._req.setTimeout(msecs, callback)
    return this
  }

  priority() {}

  // RST_STREAM: the response is reset
  close(code = NGHTTP2_NO_ERROR, callback) {
    this.rstCode = code
    if (typeof callback === 'function') this.once('close', callback)
    this._req.destroy()
  }

  destroy(err) {
    this._req.destroy(err)
    return this
  }
}

module.exports = { Http2Session, Http2Stream }
