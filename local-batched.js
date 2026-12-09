// EXPERIMENT: batched.js's binary batch protocol on tokio's LocalEventLoop.
// Same Server class, parsers, dispatch and serializers as batched.js; only
// the transport differs. Rust calls _onBatch synchronously from inside
// drive() with every request head (and body chunk) serialized since the last
// batch, and responses go back through one native.localApply per batch.
// No tokio threads, no native round trips through the libuv threadpool.
const native = require('./index.js')
const { listenOptions } = require('./local.js')
const { Server, serializeResponseHeaders, serializeResponseBodies, DEFAULT_OPTIONS } = require('./batched.js')

const EMPTY_BUFFER = Buffer.alloc(0)

class LocalBatchedServer extends Server {
  constructor(handler, options = {}) {
    // Request timeouts are not implemented on the local transport
    super(handler, { ...options, requestTimeoutMs: 0 })
    // Request heads are copied into this buffer; bigger batches arrive as a
    // fresh Buffer instead
    this._sharedHeaders = Buffer.allocUnsafe(
      options.requestHeadersBufferSize ?? DEFAULT_OPTIONS.requestHeadersBufferSize,
    )
    this._tlsOptions = options
    this._flushScheduled = false
    // Every batch's body chunks come in a fresh Buffer
    this._stableBodyChunks = true
  }

  async listen(port = 0, host = '127.0.0.1') {
    this._bind(port, host)
    this.emit('listening')
    return this
  }

  // With a path, a unix socket
  _bind(port, host, path) {
    const {
      id,
      port: bound,
      address,
      family,
    } = native.localBatchListen(
      this._onBatch.bind(this),
      this._sharedHeaders,
      port,
      host,
      // keepAliveTimeout: set by the node:http compat layer
      {
        ...listenOptions(this._tlsOptions, this.keepAliveTimeout),
        path,
        headersTimeout: this.headersTimeout,
        requestTimeout: this.requestTimeout,
        connectionsCheckingInterval: this.connectionsCheckingInterval,
        // node:http2 servers: HTTP/2 connections are sessions
        http2: this._tlsOptions.http2 === true,
      },
    )
    this._localId = id
    if (this._referenced === false) native.localSetRef(id, false)
    // net.Server reports a unix socket by its path
    this._address = path ?? { address, family, port: bound }
    this._running = true
  }

  // Client address of a request, while its connection serves it
  _peerAddress(id) {
    return native.localPeerAddress(id)
  }

  // Raw writes to a connection taken over after a timeout
  _rawWrite(id, data) {
    native.localRawWrite(id, data)
  }

  _sessionClose(id) {
    native.localSessionClose(id)
  }

  _sessionDestroy(id) {
    native.localSessionDestroy(id)
  }

  _rawEnd(id) {
    native.localRawEnd(id)
  }

  _rawDestroy(id) {
    native.localRawDestroy(id)
  }

  // server.ref()/unref(): whether the server keeps the event loop alive
  _setRef(referenced) {
    this._referenced = referenced
    if (this._localId !== undefined) native.localSetRef(this._localId, referenced)
  }

  async close() {
    await this._shutdown()
    this.emit('close')
  }

  async _shutdown() {
    this._running = false
    this._flushNow()
    if (this._localId !== undefined) {
      native.localClose(this._localId)
      this._localId = undefined
    }
  }

  // Called by Rust from inside drive(). headsLen bytes of request heads are
  // in the shared buffer unless they overflowed into `heads`; `bodies` is a
  // fresh Buffer (chunks handed to 'data' listeners may be retained) or null.
  _onBatch(headsLen, heads, bodies) {
    this._dispatching = true
    if (heads !== null || headsLen > 0) {
      const events = this._headerParsers[0].parse(heads ?? this._sharedHeaders.subarray(0, headsLen))
      this._dispatchHeaderEvents(events)
    }
    if (bodies !== null) {
      this._dispatchBodyEvents(this._bodyParsers[0].parse(bodies))
    }
    if (this._drainTicksBeforeFlush()) {
      // Flush once the nextTick chains started by the handlers ran: the
      // callback scope drains the tick queue before microtasks
      queueMicrotask(this._flushAfterTicks)
      return
    }
    this._dispatching = false
    this._flushNow()
  }

  _flushAfterTicks = () => {
    this._dispatching = false
    this._flushNow()
  }

  // Nothing here flushes by size: no estimate of the head's bytes
  _queueHeadersEvent(requestId, statusCode, headers) {
    this._responseHeadersQueue.push({ requestId, statusCode, headers, utf8: true })
    this._scheduleFlush()
  }

  // Responses produced outside a batch (async handlers) flush once at the
  // end of the event loop turn, like batched.js
  _scheduleHeadersFlush() {
    this._scheduleFlush()
  }

  _scheduleBodiesFlush() {
    this._scheduleFlush()
  }

  // Responses still flush after close(): the connections of a closed server
  // finish their in-flight requests
  _scheduleFlush() {
    if (this._dispatching || this._flushScheduled) return
    this._flushScheduled = true
    setImmediate(() => {
      this._flushScheduled = false
      this._flushNow()
    })
  }

  // localApply parses and copies synchronously, so the serialization
  // buffers are reused every flush
  _flushNow() {
    const hq = this._responseHeadersQueue
    const bq = this._responseBodiesQueue
    if (hq.length === 0 && bq.length === 0) return
    const h = hq.length > 0 ? serializeResponseHeaders(hq, this._responseHeadersBuffer) : EMPTY_BUFFER
    const b = bq.length > 0 ? serializeResponseBodies(bq, this._responseBodiesBuffer) : EMPTY_BUFFER
    hq.length = 0
    bq.length = 0
    this._pendingHeadersBytes = 0
    this._pendingBodiesBytes = 0
    native.localApply(h, b)
  }
}

function createLocalBatchedServer(handler, options) {
  return new LocalBatchedServer(handler, options)
}

module.exports = { createLocalBatchedServer, LocalBatchedServer }
