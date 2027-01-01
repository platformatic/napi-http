// The local transport, the default where it exists (see transport.js):
// batched.js's binary batch protocol on tokio's LocalEventLoop.
// Same Server class, parsers, dispatch and serializers as batched.js; only
// the transport differs. Rust calls _onBatch synchronously from inside
// drive() with every request head (and body chunk) serialized since the last
// batch, and responses go back through one native.localApply per batch.
// No tokio threads, no native round trips through the libuv threadpool.
const native = require('./index.js')
const { listenOptions } = require('./local.js')
const { RequestScope } = require('./async-scope.js')
const {
  Server,
  headerListSize,
  writeHeaderList,
  writeString,
  writeId,
  serializeHeaderBlock,
  DEFAULT_OPTIONS,
  RESPONSE_TRAILERS,
  RESPONSE_RESET,
  RESPONSE_CHUNK_APART,
  RESPONSE_WANT_DRAIN,
  REQUEST_CHUNK_APART,
  goesApart,
  splitHuge,
  APART_MAX,
} = require('./batched.js')

// Set in the status of a response head whose body follows it: a whole
// response (RESPONSE_COMPLETE in src/lib.rs)
const RESPONSE_COMPLETE = 0x8000
// What _onBatch gets for a length once the closed server's last connection
// ended (BATCH_SERVER_CLOSED in src/local_loop.rs)
const BATCH_SERVER_CLOSED = 0xffffffff
// Set in what _onBatch returns: the batch left something that the tick
// queue or a microtask may go on with (BATCH_DRAINS in src/local_loop.rs)
const BATCH_DRAINS = 1
// Whether a batch that was answered whole still needs a callback scope for
// what its handlers queued with process.nextTick(), queueMicrotask() or an
// await. Up to Node.js 24 it does not: in the check phase of every turn of
// the event loop, before the immediates, Node.js closes a callback scope of
// its own, and that runs both queues (Environment::CheckImmediate() calls
// RunAndClearNativeImmediates(), which opens one whatever there is to run).
// Node.js 26 returns from both when there is no immediate, so nothing would
// run the queues before the next event of the process, which may be a long
// time coming. __test__/local-turn.spec.ts holds 22 and 24 to what they
// do; anything else gets the scope, a runtime that only says it is Node.js
// included.
const NODE_MAJOR = Number(process.versions.node.split('.')[0])
const SCOPE_EVERY_BATCH =
  !(NODE_MAJOR <= 24) || process.versions.bun !== undefined || process.versions.deno !== undefined
// What a request gets that the server answers in the handler's place: a
// head over maxHeaderSize, and a handler that does not answer within
// requestTimeoutMs. Both close the connection, like on the thread
// transport.
const REFUSAL_HEADERS = ['content-type', 'text/plain', 'connection', 'close']
// How many times the sweeper looks at a request before requestTimeoutMs
// passed for it (see _sweep)
const SWEEPS_PER_TIMEOUT = 4

// The smaller of two timeouts, where 0 is none
function soonest(a, b) {
  return a === 0 ? b : b === 0 ? a : Math.min(a, b)
}

// The chunks of a response are kept next to its head, in case the
// response ends with them, up to this many bytes (see _queueDataEvent)
const WHOLE_BODY_MAX = 64 * 1024

// A buffer that grew past this for one batch is not kept for the next
const KEPT_BUFFER_MAX = 1024 * 1024
// A batch that holds this much goes to Rust once the response being
// written is whole, before the handlers that follow add to it. Large
// responses then pass through buffers of about this size, written and
// copied while they are in the CPU's cache, instead of one buffer as large
// as all of them, which is allocated anew for every batch once it is past
// KEPT_BUFFER_MAX.
const BATCH_FULL = 64 * 1024

// A large Buffer of a response body is not written into the batch: Rust
// gets the Buffer itself, next to the batch, which has an event marked
// RESPONSE_CHUNK_APART in its place (goesApart() of batched.js says which
// ones, and why; see local_apply_apart in src/local_loop/batch.rs).
// One of the two streams of a batch of responses (heads and bodies), while
// it is written. Responses are serialized where they are produced,
// straight into the buffer localApply() gets: nothing is queued in
// between, and nothing is allocated for a response.
// The most bytes writeBody() takes for `data` after its length: a string's
// are known once it is written (at most 3 per char)
function bodySize(data) {
  return data === null ? 0 : typeof data === 'string' ? data.length * 3 : data.length
}

// Writes the length of `data` (a string, a Buffer, or null for nothing) in
// 4 bytes at `offset` of a BatchBuffer with room for it, then its bytes.
// Returns the offset after them.
function writeBody(batch, offset, data) {
  let length = 0
  if (typeof data === 'string') {
    length = writeString(batch.buffer, batch.view, data, offset + 4)
  } else if (data !== null) {
    length = data.length
    batch.buffer.set(data, offset + 4)
  }
  batch.view.setUint32(offset, length, true)
  return offset + 4 + length
}

// The most bytes of one stream of a batch (see BatchBuffer._grow)
const BATCH_MAX = 0xffffffff

class BatchBuffer {
  constructor(size) {
    this.offset = 0
    // The buffer it starts with and comes back to. Rust knows where the
    // one of the heads is: see _handBack.
    this.home = Buffer.allocUnsafe(size)
    this._homeView = new DataView(this.home.buffer, this.home.byteOffset, this.home.byteLength)
    this.buffer = this.home
    this.view = this._homeView
  }

  _use(buffer) {
    this.buffer = buffer
    this.view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength)
  }

  // Makes room for `bytes` more: the buffer and the view may be other
  // ones afterwards
  reserve(bytes) {
    if (this.offset + bytes > this.buffer.length) this._grow(bytes)
  }

  _grow(bytes) {
    // Rust is told how much of the buffer was written in 32 bits: what
    // would take a batch past them is refused, where it is written
    if (this.offset + bytes > BATCH_MAX) {
      const error = new RangeError(`A batch of responses can be ${BATCH_MAX} bytes at most`)
      error.code = 'ERR_OUT_OF_RANGE'
      throw error
    }
    const grown = Buffer.allocUnsafe(Math.max(this.buffer.length * 2, this.offset + bytes))
    this.buffer.copy(grown, 0, 0, this.offset)
    this._use(grown)
  }

  // After localApply() copied what was written
  reset() {
    this.offset = 0
    if (this.buffer.length > KEPT_BUFFER_MAX && this.buffer !== this.home) {
      this.buffer = this.home
      this.view = this._homeView
    }
  }
}

class LocalBatchedServer extends Server {
  constructor(handler, options = {}) {
    // The handler's deadline is kept here (see _sweep), and not by the
    // base class, which stamps every request with the time for it
    super(handler, { ...options, requestTimeoutMs: 0 })
    this._handlerTimeoutMs = options.requestTimeoutMs ?? DEFAULT_OPTIONS.requestTimeoutMs
    this._headersTimeoutMs = options.headersTimeoutMs ?? DEFAULT_OPTIONS.headersTimeoutMs
    // The requests the sweeper found without an answer, by id, with the
    // sweep that found each first
    this._unanswered = new Map()
    this._sweeps = 0
    // Request heads are copied into this buffer; bigger batches arrive as a
    // fresh Buffer instead
    this._sharedHeaders = Buffer.allocUnsafe(
      options.requestHeadersBufferSize ?? DEFAULT_OPTIONS.requestHeadersBufferSize,
    )
    // Made once: a batch of heads is read without a Buffer or a view of
    // its own (see HeaderParser.parse)
    this._sharedHeadersView = new DataView(
      this._sharedHeaders.buffer,
      this._sharedHeaders.byteOffset,
      this._sharedHeaders.byteLength,
    )
    this._tlsOptions = options
    this._flushScheduled = false
    // The batch of responses being written (see BatchBuffer)
    this._heads = new BatchBuffer(this._responseHeadersBuffer.length)
    this._bodies = new BatchBuffer(this._responseBodiesBuffer.length)
    // The response whose head is the last thing in the batch's heads
    // (0: none), where the head starts, and where the body kept next to
    // it does (-1: none yet). See _queueDataEvent.
    this._open = 0
    this._openHead = 0
    this._openBody = -1
    // How many bytes the Buffers are that go next to the batch
    // (`_apart`, in the order of their events in its bodies)
    this._apartBytes = 0
    // The responses that asked to hear when what they wrote is sent
    // (_queueWantDrain), until the batch goes
    this._marks = []
    // Every batch's body chunks come in a fresh Buffer
    this._stableBodyChunks = true
    // Whether serving a request queues ticks of the server's own, whatever
    // its handler does (the node:http compat layer does): see _handBack
    this._ticksPerRequest = false
  }

  get transport() {
    return 'local'
  }

  async listen(port = 0, host = '127.0.0.1') {
    this._bind(port, host)
    this.emit('listening')
    return this
  }

  // With a path, a unix socket
  _bind(port, host, path) {
    // What listen() was called in is what handlers start in
    this._scope = new RequestScope(this._scopeType)
    const {
      id,
      port: bound,
      address,
      family,
    } = native.localBatchListen(
      this._onBatch.bind(this),
      this._sharedHeaders,
      this._heads.home,
      port,
      host,
      // keepAliveTimeout: set by the node:http compat layer. A connection
      // waits that long for a request head, the first one included, which
      // is what headersTimeoutMs bounds too: the shorter of the two counts,
      // like on the thread transport.
      {
        ...listenOptions(this._tlsOptions, soonest(this.keepAliveTimeout ?? 0, this._headersTimeoutMs)),
        path,
        headersTimeout: this.headersTimeout,
        requestTimeout: this.requestTimeout,
        connectionsCheckingInterval: this.connectionsCheckingInterval,
        maxRequestsPerSocket: this.maxRequestsPerSocket,
        // As on the thread transport
        maxHeaderSize: this._tlsOptions.maxHeaderSize ?? DEFAULT_OPTIONS.maxHeaderSize,
        maxBodyBytes: this._tlsOptions.maxBodyBytes ?? DEFAULT_OPTIONS.maxBodyBytes,
        // HTTP/3 too, on the UDP port of the same number
        http3: this._tlsOptions.http3 === true,
        // node:http2 servers: HTTP/2 connections are sessions
        http2: this._tlsOptions.http2 === true,
        // `http2: false`: HTTP/1.1 only, like the servers of node:http
        http1Only: this._tlsOptions.http2 === false,
      },
    )
    this._localId = id
    // Who writes the batches of responses (see _flushNow): they still
    // flush after close(), which forgets the id above
    this._applyId = id
    if (this._features) native.localSetFeatures(id, this._features)
    if (this._referenced === false) native.localSetRef(id, false)
    // net.Server reports a unix socket by its path
    this._address = path ?? { address, family, port: bound }
    this._running = true
    if (this._handlerTimeoutMs > 0) {
      this._sweeper = setInterval(this._sweep, Math.max(1, Math.ceil(this._handlerTimeoutMs / SWEEPS_PER_TIMEOUT)))
      this._sweeper.unref()
    }
  }

  // requestTimeoutMs: a request whose handler gave no response head in that
  // time gets a 503 that closes its connection. No request is stamped with
  // the time it came at: the sweeper notes the ones it finds waiting, and
  // answers those it still finds SWEEPS_PER_TIMEOUT sweeps later, which is
  // between requestTimeoutMs and a quarter more after they came.
  _sweep = () => {
    const sweep = ++this._sweeps
    const before = this._unanswered
    const unanswered = new Map()
    for (const [id, req] of this._requests) {
      const res = req._response
      // A response that started is the handler's to finish
      if (res === null || res._headersSent || res._ended) continue
      const first = before.get(id) ?? sweep
      if (sweep - first < SWEEPS_PER_TIMEOUT) unanswered.set(id, first)
      else this._refuse(id, req, 503, 'Service Unavailable')
    }
    this._unanswered = unanswered
  }

  // Answers request `id` in its handler's place. What the handler does with
  // the response afterwards is dropped, and both hear 'close', as when
  // their client went away.
  _refuse(id, req, status, text) {
    const res = req._response
    res._headersSent = true
    res._ended = true
    this._queueResponse(id, status, REFUSAL_HEADERS, text)
    req.emit('aborted')
    req.emit('close')
    res.emit('close')
  }

  // A request head over maxHeaderSize gets a 431, and no handler (see
  // Server._handleRequestStart)
  _refuseHead(id) {
    this._queueResponse(id, 431, REFUSAL_HEADERS, null)
  }

  // Client address of a request, while its connection serves it
  _peerAddress(id) {
    return native.localPeerAddress(id)
  }

  // What the server's listeners ask of its connections
  _setFeatures(features) {
    this._features = features
    if (this._localId !== undefined) native.localSetFeatures(this._localId, features)
  }

  // Interim responses (their bytes) ahead of the response of request `id`
  _writeInterim(id, data) {
    native.localWriteInterim(id, data)
  }

  // Starts reading the body of a request whose body waited ('checkContinue')
  _readBody(id) {
    native.localReadBody(id)
  }

  // Raw writes to a connection taken from hyper (see batched.js)
  _rawWrite(id, data) {
    return native.localRawWrite(id, data)
  }

  _rawTake(id, socket) {
    const taken = native.localRawTake(id)
    if (taken === null) return null
    if (this._raws === null) this._raws = new Map()
    this._raws.set(id, socket)
    return taken
  }

  _rawWantDrain(id) {
    return native.localRawWantDrain(id)
  }

  _rawPause(id, paused) {
    native.localRawPause(id, paused)
  }

  _pauseBody(id, paused) {
    native.localPauseBody(this._applyId, id, paused)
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

  // Resolves once the last connection ended: the ones serving a request
  // finish it first, like on node:http
  async _shutdown() {
    this._running = false
    if (this._sweeper) {
      clearInterval(this._sweeper)
      this._sweeper = null
    }
    this._flushNow()
    if (this._localId !== undefined) {
      const id = this._localId
      this._localId = undefined
      const closed = new Promise((resolve) => {
        this._onClosed = resolve
      })
      // For closeAllConnections() after close()
      this._closingId = id
      if (!native.localClose(id)) await closed
      this._closingId = undefined
      this._onClosed = null
      this._closeRaws()
    }
  }

  // http.Server.closeAllConnections(): requests in flight are dropped too
  _closeAllConnections() {
    const id = this._localId ?? this._closingId
    if (id !== undefined) native.localCloseAllConnections(id)
  }

  // Called by Rust from inside drive(). headsLen bytes of request heads are
  // in the shared buffer unless they overflowed into `heads`; `bodies` is a
  // fresh Buffer (chunks handed to 'data' listeners may be retained) or null.
  // `apart` has the large chunks, each a Buffer over the memory it was read
  // into, in the order of their events in `bodies`; null without any.
  //
  // Returns what Rust does next (see _handBack).
  _onBatch(headsLen, heads, bodies, apart) {
    if (headsLen === BATCH_SERVER_CLOSED) {
      // The server closed and its last connection ended (see _shutdown)
      this._onClosed?.()
      return BATCH_DRAINS
    }
    this._dispatching = true
    // Body events have listeners that go on in a later tick as often as not
    this._leftOpen = bodies !== null || this._ticksPerRequest || SCOPE_EVERY_BATCH
    if (heads !== null || headsLen > 0) {
      // Every head is dispatched as it is read (see HeaderParser.parse)
      if (heads !== null) this._headerParsers[0].parse(heads, this, this._shareHeads)
      else this._headerParsers[0].parse(this._sharedHeaders, this, this._shareHeads, headsLen, this._sharedHeadersView)
    }
    if (bodies !== null) {
      const events = this._bodyParsers[0].parse(bodies)
      if (apart !== null) {
        let next = 0
        for (let i = 0; i < events.length; i++) {
          const event = events[i]
          if (event.len !== REQUEST_CHUNK_APART) continue
          event.data = apart[next++]
          event.len = event.data.length
        }
      }
      this._dispatchBodyEvents(events)
    }
    if (this._drainTicksBeforeFlush()) {
      // Flush once the nextTick chains started by the handlers ran: the
      // callback scope drains the tick queue before microtasks
      queueMicrotask(this._flushAfterTicks)
      return BATCH_DRAINS
    }
    this._dispatching = false
    return this._handBack()
  }

  // The end of _onBatch: the responses its handlers wrote go to Rust, and
  // Rust hears whether the batch left work for the tick queue or the
  // microtasks, which it then runs (the callback scope that does it costs
  // about as much as serving a small request, so where Node.js runs them
  // in every turn anyway, a batch that was answered whole goes without:
  // see SCOPE_EVERY_BATCH. What its handlers queued for later runs before
  // the event loop moves on either way).
  //
  // The responses are the result too when they are whole and where Rust
  // looks for them (the heads' home buffer, from its start): twice their
  // bytes, plus BATCH_DRAINS. That spares the call of localApply(), which
  // is a fifth of the turn of a single request. Anything else goes that
  // way, as from outside a batch.
  _handBack() {
    const drains = this._leftOpen ? BATCH_DRAINS : 0
    const heads = this._heads
    const bodies = this._bodies
    if (this._marks.length !== 0) this._writeMarks()
    if (heads.offset === 0 && bodies.offset === 0) return drains
    // A response that did not end in this batch streams
    if (this._open !== 0) this._settle()
    if (bodies.offset !== 0 || this._apart.length !== 0 || heads.buffer !== heads.home) {
      this._flushNow()
      return drains
    }
    const written = heads.offset
    heads.offset = 0
    return written * 2 + drains
  }

  _flushAfterTicks = () => {
    this._dispatching = false
    this._flushNow()
  }

  // Responses are written into the batch as they come (see BatchBuffer):
  // the queues of the exchange path stay empty.
  //
  // A response that is whole when its head is sent (res.end() before
  // anything else) is one event of the heads stream: the head, marked
  // RESPONSE_COMPLETE, and the body. The bodies stream has nothing for it,
  // and Rust nothing to match. A head followed at once by its chunks and
  // the end (res.write() then res.end(), and every response of node:http
  // compat, which hands them over one by one) becomes the same event:
  // while a head is the last thing written (`_open`), the chunks of its
  // response are kept next to it, one after the other, as one body of up
  // to WHOLE_BODY_MAX, and its end marks it whole. Anything else first
  // moves that body to the bodies stream, as one chunk (_settle).

  _queueHeadersEvent(requestId, statusCode, headers, utf8 = true) {
    if (this._open !== 0) this._settle()
    const heads = this._heads
    heads.reserve(10 + headerListSize(headers, utf8))
    const view = heads.view
    const offset = heads.offset
    writeId(view, offset, requestId)
    view.setUint16(offset + 8, statusCode, true)
    heads.offset = writeHeaderList(heads.buffer, view, offset + 10, headers, utf8)
    this._open = requestId
    this._openHead = offset
    this._openBody = -1
    this._scheduleFlush()
  }

  // A whole response: the head and the body (a string, a Buffer or null)
  _queueResponse(requestId, statusCode, headers, data) {
    if (goesApart(data)) {
      // The head alone, then the body and its end on the stream of body
      // events: Rust puts them together again, with the length
      this._queueHeadersEvent(requestId, statusCode, headers)
      this._queueApart(requestId, data)
      this._queueEndEvent(requestId)
      return
    }
    if (this._open !== 0) this._settle()
    const heads = this._heads
    heads.reserve(14 + headerListSize(headers, true) + bodySize(data))
    const view = heads.view
    const offset = heads.offset
    writeId(view, offset, requestId)
    view.setUint16(offset + 8, statusCode | RESPONSE_COMPLETE, true)
    heads.offset = writeBody(heads, writeHeaderList(heads.buffer, view, offset + 10, headers, true), data)
    this._cleanup(requestId)
    if (heads.offset >= BATCH_FULL) this._flushNow()
    else this._scheduleFlush()
  }

  // A large Buffer of a body: an event without bytes in the batch, and the
  // Buffer next to it
  _queueApart(requestId, data) {
    // 4 GiB or more: no event says its length
    if (data.length >= APART_MAX) {
      const parts = splitHuge(data)
      for (let i = 0; i < parts.length; i++) this._queueApart(requestId, parts[i])
      return
    }
    // What was written of this response next to its head comes first
    if (requestId === this._open) this._settle()
    const bodies = this._bodies
    bodies.reserve(12)
    writeId(bodies.view, bodies.offset, requestId)
    bodies.view.setUint32(bodies.offset + 8, RESPONSE_CHUNK_APART, true)
    bodies.offset += 12
    this._apart.push(data)
    this._apartBytes += data.length
    this._scheduleFlush()
  }

  // `data`: a string or a Buffer, not empty
  _queueDataEvent(requestId, data) {
    if (goesApart(data)) return this._queueApart(requestId, data)
    if (requestId === this._open) {
      const heads = this._heads
      const body = this._openBody
      if (body === -1) {
        if (data.length <= WHOLE_BODY_MAX) {
          // The first chunk, right after its head
          heads.reserve(4 + bodySize(data))
          this._openBody = heads.offset
          heads.offset = writeBody(heads, heads.offset, data)
          return
        }
      } else if (heads.offset - body - 4 + data.length <= WHOLE_BODY_MAX) {
        // One more, after the others: they are one body, as long as all
        // of them together
        heads.reserve(bodySize(data))
        const offset = heads.offset
        if (typeof data === 'string') {
          heads.offset = offset + writeString(heads.buffer, heads.view, data, offset)
        } else {
          heads.buffer.set(data, offset)
          heads.offset = offset + data.length
        }
        heads.view.setUint32(body, heads.offset - body - 4, true)
        return
      }
      this._settle()
    }
    const bodies = this._bodies
    bodies.reserve(12 + bodySize(data))
    writeId(bodies.view, bodies.offset, requestId)
    bodies.offset = writeBody(bodies, bodies.offset + 8, data)
    this._scheduleFlush()
  }

  // A body event without data: the end of a response, or its reset
  _queueMarker(requestId, marker) {
    if (requestId === this._open) this._settle()
    const bodies = this._bodies
    bodies.reserve(12)
    writeId(bodies.view, bodies.offset, requestId)
    bodies.view.setUint32(bodies.offset + 8, marker, true)
    bodies.offset += 12
    // A response ends here: what was written of it in this batch goes with
    // its end (a head, its chunks and its end that arrive together are sent
    // with a content-length), and a batch of large ones goes now
    if (bodies.offset >= BATCH_FULL || this._heads.offset >= BATCH_FULL || this._apartBytes >= BATCH_FULL) {
      this._flushNow()
    } else this._scheduleFlush()
  }

  _queueEndEvent(requestId) {
    if (requestId === this._open) {
      // Its head, and at most one chunk: the response is whole after all
      const heads = this._heads
      if (this._openBody === -1) {
        heads.reserve(4)
        heads.offset = writeBody(heads, heads.offset, null)
      }
      const status = this._openHead + 8
      heads.view.setUint16(status, heads.view.getUint16(status, true) | RESPONSE_COMPLETE, true)
      this._open = 0
      this._cleanup(requestId)
      // Whole now, and maybe large (see BATCH_FULL)
      if (heads.offset >= BATCH_FULL) this._flushNow()
      return
    }
    this._queueMarker(requestId, 0)
    this._cleanup(requestId)
  }

  _queueResetEvent(requestId) {
    this._queueMarker(requestId, RESPONSE_RESET)
  }

  // Written with the batch (_flushNow), for the responses that are still
  // open then: one that is written and ended in the same turn stays whole,
  // with its length, as if write() had not returned false
  _queueWantDrain(requestId) {
    this._marks.push(requestId)
    this._scheduleFlush()
  }

  _writeMarks() {
    const marks = this._marks
    const bodies = this._bodies
    for (let i = 0; i < marks.length; i++) {
      const requestId = marks[i]
      // Ended, or its client left
      if (!this._drains.has(requestId)) continue
      if (requestId === this._open) this._settle()
      bodies.reserve(12)
      writeId(bodies.view, bodies.offset, requestId)
      bodies.view.setUint32(bodies.offset + 8, RESPONSE_WANT_DRAIN, true)
      bodies.offset += 12
    }
    marks.length = 0
  }

  // res.addTrailers(): the block's length, then the block (the end of the
  // response follows, which flushes)
  _queueTrailersEvent(requestId, pairs) {
    if (requestId === this._open) this._settle()
    const block = serializeHeaderBlock(pairs)
    const bodies = this._bodies
    bodies.reserve(16 + block.length)
    const offset = bodies.offset
    writeId(bodies.view, offset, requestId)
    bodies.view.setUint32(offset + 8, RESPONSE_TRAILERS, true)
    bodies.offset = writeBody(bodies, offset + 12, block)
  }

  // The head written last stays a head alone: the chunk kept next to it,
  // if there is one, becomes the first event of its body
  _settle() {
    const requestId = this._open
    const body = this._openBody
    this._open = 0
    if (body === -1) return
    const heads = this._heads
    const bodies = this._bodies
    // Its length and its bytes, as they are
    const size = heads.offset - body
    bodies.reserve(8 + size)
    writeId(bodies.view, bodies.offset, requestId)
    heads.buffer.copy(bodies.buffer, bodies.offset + 8, body, heads.offset)
    bodies.offset += 8 + size
    heads.offset = body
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

  // localApply parses and copies synchronously, so the buffers are written
  // again for the next batch.
  //
  // Rust reads a batch whole before it acts on any of it, and throws for
  // one it cannot read: nothing of it was sent then. Such a batch is
  // dropped here, and reported: thrown out of this function it would stay
  // in the buffers, with every response written after it, and end the
  // process from the timer that flushes.
  _flushNow() {
    const heads = this._heads
    const bodies = this._bodies
    if (this._marks.length !== 0) this._writeMarks()
    if (heads.offset === 0 && bodies.offset === 0) return
    // A response that did not end in this batch streams
    if (this._open !== 0) this._settle()
    const apart = this._apart
    try {
      // The buffers as they are, and how much of them was written: a Buffer
      // of that part would be made for every batch
      if (apart.length === 0) {
        native.localApply(this._applyId, heads.buffer, heads.offset, bodies.buffer, bodies.offset)
      } else {
        // Rust holds them from here on
        native.localApplyApart(this._applyId, heads.buffer, heads.offset, bodies.buffer, bodies.offset, apart)
      }
    } catch (err) {
      console.error('Responses flush error:', err)
    } finally {
      if (apart.length !== 0) {
        apart.length = 0
        this._apartBytes = 0
      }
      heads.reset()
      bodies.reset()
    }
  }
}

function createLocalBatchedServer(handler, options) {
  return new LocalBatchedServer(handler, options)
}

module.exports = { createLocalBatchedServer, LocalBatchedServer, BatchBuffer }
