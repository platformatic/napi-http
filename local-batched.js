// EXPERIMENT: batched.js's binary batch protocol on tokio's LocalEventLoop.
// Same Server class, parsers, dispatch and serializers as batched.js; only
// the transport differs. Rust calls _onBatch synchronously from inside
// drive() with every request head (and body chunk) serialized since the last
// batch, and responses go back through one native.localApply per batch.
// No tokio threads, no native round trips through the libuv threadpool.
const native = require('./index.js')
const { tlsOptions } = require('./local.js')
const { Server, serializeResponseHeaders, serializeResponseBodies, DEFAULT_OPTIONS } = require('./batched.js')

const EMPTY_BUFFER = Buffer.alloc(0)

class LocalBatchedServer extends Server {
  constructor(handler, options = {}) {
    // Request timeouts are not implemented on the local transport
    super(handler, { ...options, requestTimeoutMs: 0 })
    // Request heads are copied into this buffer; bigger batches arrive as a
    // fresh Buffer instead
    this._sharedHeaders = Buffer.allocUnsafe(options.requestHeadersBufferSize ?? DEFAULT_OPTIONS.requestHeadersBufferSize)
    // node:https-style key/cert (PEM strings or Buffers): serve HTTPS
    this._tls = tlsOptions(options)
    this._flushScheduled = false
    // Every batch's body chunks come in a fresh Buffer
    this._stableBodyChunks = true
  }

  async listen(port = 0, host = '127.0.0.1') {
    this._bind(port, host)
    this.emit('listening')
    return this
  }

  _bind(port, host) {
    const bound = native.localBatchListen(this._onBatch.bind(this), this._sharedHeaders, port, host, this._tls)
    this._address = { address: host, family: host.includes(':') ? 'IPv6' : 'IPv4', port: bound }
    this._running = true
  }

  async close() {
    await this._shutdown()
    this.emit('close')
  }

  async _shutdown() {
    this._running = false
    native.localClose()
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

  // Responses produced outside a batch (async handlers) flush once at the
  // end of the event loop turn, like batched.js
  _scheduleHeadersFlush() {
    this._scheduleFlush()
  }

  _scheduleBodiesFlush() {
    this._scheduleFlush()
  }

  _scheduleFlush() {
    if (!this._running || this._dispatching || this._flushScheduled) return
    this._flushScheduled = true
    setImmediate(() => {
      this._flushScheduled = false
      this._flushNow()
    })
  }

  // localApply parses and copies synchronously, so the serialization
  // buffers are reused every flush
  _flushNow() {
    if (!this._running) return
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
