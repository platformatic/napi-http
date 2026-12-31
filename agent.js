'use strict'

// EXPERIMENT: an undici dispatcher on tokio's LocalEventLoop.
//
// The batched server transport, the other way around: hyper's HTTP/1.1
// client runs on the JS thread, inside the reactor that libuv drives
// (src/local_loop/client.rs). dispatch() appends each request to a buffer
// shared with Rust, which reads it at the end of the reactor's tick without
// a native call, and everything Rust received during a tick comes back in
// one _onBatch call. Connections are pooled per origin in Rust.
//
// Request validation, the handler protocol and the close()/destroy() state
// machine are undici's own (its Request and DispatcherBase classes), so the
// agent behaves like undici's Agent for the request(), stream(), pipeline()
// and fetch() APIs and for interceptors. HTTP/1.1 only: no HTTP/2, no
// upgrade or CONNECT (so no WebSocket and no proxy tunnels) yet.

const tls = require('node:tls')
const { Dispatcher1Wrapper, errors } = require('undici')
// undici internals: there is no public way to share its request handling
const DispatcherBase = require('undici/lib/dispatcher/dispatcher-base.js')
const Request = require('undici/lib/core/request.js')
const util = require('undici/lib/core/util.js')
const { kDispatch, kClose, kDestroy } = require('undici/lib/core/symbols.js')
const native = require('./lib/index.js')

const {
  InvalidArgumentError,
  RequestAbortedError,
  RequestContentLengthMismatchError,
  NotSupportedError,
  SocketError,
  HeadersTimeoutError,
  BodyTimeoutError,
  ConnectTimeoutError,
  HTTPParserError,
} = errors

// The protocol of src/local_loop/client.rs. Everything is made of
// little-endian 32-bit words, read and written through typed arrays.
const COMMANDS_HEADER = 8
const OP_REQUEST = 1
const OP_ABORT = 2
const OP_PAUSE = 3
const OP_RESUME = 4
const FLAG_STREAM = 1
const FLAG_RESET = 2
const DEFAULT_TIMEOUT = 0xffffffff
const EVENT_HEAD = 1
const EVENT_DATA = 2
const EVENT_END = 3
const EVENT_ERROR = 4
const EVENT_DRAIN = 5
const ERROR_SOCKET = 1
const ERROR_HEADERS_TIMEOUT = 2
const ERROR_BODY_TIMEOUT = 3
const ERROR_CONNECT_TIMEOUT = 4
const ERROR_CODE = 5
const ERROR_PARSE = 6
const ERROR_INVALID = 7

const COMMANDS_SIZE = 256 * 1024
const EVENTS_SIZE = 256 * 1024
// Fixed bodies up to this size travel with their request's command;
// bigger ones go through a native call of their own
const INLINE_BODY_MAX = 16 * 1024
const REQUEST_WORDS = 7

const EMPTY_BUFFER = Buffer.alloc(0)

// One set of buffers per thread, shared by all its agents
const commandsMemory = new ArrayBuffer(COMMANDS_SIZE)
const commands = Buffer.from(commandsMemory)
// [0]: where the next command goes, [1]: whether the reactor is driving
const commandWords = new Uint32Array(commandsMemory)
const eventsMemory = new ArrayBuffer(EVENTS_SIZE)
const events = Buffer.from(eventsMemory)
const eventWords = new Uint32Array(eventsMemory)

// Requests in flight, of every agent of the thread. An id is a slot of
// this table and the generation of its use (the bits above SLOT_BITS):
// slots are reused right away, and events of an aborted request can still
// be in the batch when the next one takes its slot.
const SLOT_BITS = 22
const SLOT_MASK = (1 << SLOT_BITS) - 1
const GENERATIONS = 1 << (32 - SLOT_BITS)
const slots = []
const generations = []
const freeSlots = []
let ready = false
let driveScheduled = false
// Index: the code events carry instead of a header name
let headerNames = null
// Index: status code. The reason phrases events leave out
let statusTexts = null
let defaultRoots = null

function setup() {
  if (typeof native.clientSetup !== 'function') {
    throw new NotSupportedError('the LocalEventLoop agent is not available on this platform')
  }
  commandWords[0] = COMMANDS_HEADER
  native.clientSetup(onBatch, commands, events)
  headerNames = [undefined, ...native.clientHeaderNames()]
  statusTexts = native.clientStatusTexts()
  ready = true
}

function pad(length) {
  return (length + 3) & ~3
}

// A drive reads the commands after its tick. Outside of one, the reactor
// is driven once at the end of the event loop turn, for everything
// dispatched during it.
function scheduleDrive() {
  if (commandWords[1] !== 0 || driveScheduled) return
  driveScheduled = true
  setImmediate(drive)
}

function drive() {
  driveScheduled = false
  native.clientDrive()
}

// Room for a command of `size` bytes: its offset, or -1 if it can never fit
function reserve(size) {
  let offset = commandWords[0]
  if (offset + size > COMMANDS_SIZE) {
    if (COMMANDS_HEADER + size > COMMANDS_SIZE) return -1
    native.clientDrain()
    offset = commandWords[0]
  }
  return offset
}

function writeCommand(op, id) {
  const offset = reserve(8)
  const word = offset >> 2
  commandWords[word] = op
  commandWords[word + 1] = id
  commandWords[0] = offset + 8
  scheduleDrive()
}

// A request from dispatch() to the end of its response
class Running {
  constructor(agent, request) {
    this.agent = agent
    this.request = request
    this.id = 0
    // In the table: Rust knows it
    this.registered = false
    // The handler paused the response; what arrives meanwhile waits here
    this.paused = false
    this.backlog = null
    // Streamed request body: its drain listener, and how to stop it
    this.onDrain = null
    this.stopUpload = null
    this.resume = () => resume(this)
    this.abort = (err) => abort(this, err)
  }
}

// Gives `running` a slot, and its id
function register(running) {
  let slot
  if (freeSlots.length !== 0) {
    slot = freeSlots.pop()
  } else {
    slot = slots.length
    if (slot > SLOT_MASK) throw new errors.UndiciError('too many requests in flight')
    generations.push(0)
  }
  const generation = (generations[slot] + 1) % GENERATIONS
  generations[slot] = generation
  slots[slot] = running
  running.id = ((generation << SLOT_BITS) | slot) >>> 0
  running.registered = true
}

// The request in flight with this id, if it still is
function lookup(id) {
  const running = slots[id & SLOT_MASK]
  return running !== undefined && running.id === id ? running : undefined
}

// The request left the table: its upload stops, its agent may finish closing
function release(running, err) {
  const slot = running.id & SLOT_MASK
  slots[slot] = undefined
  freeSlots.push(slot)
  running.registered = false
  if (running.stopUpload !== null) running.stopUpload(err)
  running.agent._settled()
}

function fail(running, err) {
  const { request } = running
  if (request.aborted || request.completed) return
  try {
    request.onResponseError(err)
  } catch (thrown) {
    running.agent.emit('error', thrown)
  }
}

// Handlers abort through their controller: the request fails here, and
// Rust drops its connection
function abort(running, err) {
  const { request } = running
  if (request.aborted || request.completed) return
  if (running.registered) {
    release(running, err)
    writeCommand(OP_ABORT, running.id)
  }
  fail(running, err || new RequestAbortedError())
}

function pause(running) {
  if (running.paused || !running.registered) return
  running.paused = true
  writeCommand(OP_PAUSE, running.id)
}

// controller.resume(): first what arrived while paused, then Rust reads on
function resume(running) {
  if (!running.paused) return
  running.paused = false
  const backlog = running.backlog
  if (backlog !== null) {
    running.backlog = null
    for (let i = 0; i < backlog.length; i++) {
      if (!running.registered) return
      const item = backlog[i]
      if (Buffer.isBuffer(item)) {
        if (running.request.onResponseData(item) === false) {
          // Paused again: the rest waits for the next resume()
          running.paused = true
          if (i + 1 < backlog.length) running.backlog = backlog.slice(i + 1)
          return
        }
      } else {
        complete(running, item)
        return
      }
    }
  }
  if (running.registered) writeCommand(OP_RESUME, running.id)
}

function complete(running, trailers) {
  release(running, null)
  running.request.onResponseEnd(trailers)
}

function makeError(kind, code, message) {
  switch (kind) {
    case ERROR_HEADERS_TIMEOUT:
      return new HeadersTimeoutError()
    case ERROR_BODY_TIMEOUT:
      return new BodyTimeoutError()
    case ERROR_CONNECT_TIMEOUT:
      return new ConnectTimeoutError()
    case ERROR_CODE: {
      // `connect ECONNREFUSED 127.0.0.1:80`, like node:net's errors
      const err = new Error(message)
      err.code = code
      const syscall = /^(connect|read|write|getaddrinfo) /.exec(message)
      if (syscall !== null) {
        err.syscall = syscall[1]
        const target = message.slice(message.lastIndexOf(' ') + 1)
        if (err.syscall === 'getaddrinfo') err.hostname = target
      }
      return err
    }
    case ERROR_PARSE:
      return new HTTPParserError(message, 'INVALID_RESPONSE')
    case ERROR_INVALID:
      return new InvalidArgumentError(message)
    case ERROR_SOCKET:
    default:
      return new SocketError(message)
  }
}

// Where readHeaders() stopped
let cursor = 0

// `count` headers at `cursor`, as undici's parsed headers: lower-case
// names, latin1 values, repeated headers in an array
function readHeaders(buffer, words, count) {
  const headers = {}
  let offset = cursor
  for (let i = 0; i < count; i++) {
    const word = offset >> 2
    const nameWord = words[word]
    const valueLength = words[word + 1]
    offset += 8
    const code = nameWord >>> 16
    let name
    let existing
    if (code !== 0) {
      name = headerNames[code]
      existing = headers[name]
    } else {
      const nameLength = nameWord & 0xffff
      name = buffer.latin1Slice(offset, offset + nameLength)
      offset += nameLength
      // Not what an object inherits (constructor, toString, ...)
      existing = Object.hasOwn(headers, name) ? headers[name] : undefined
    }
    const value = buffer.latin1Slice(offset, offset + valueLength)
    offset = pad(offset + valueLength)
    if (existing === undefined) {
      if (name === '__proto__') {
        Object.defineProperty(headers, name, { value, enumerable: true, configurable: true, writable: true })
      } else {
        headers[name] = value
      }
    } else if (typeof existing === 'string') {
      headers[name] = [existing, value]
    } else {
      existing.push(value)
    }
  }
  cursor = offset
  return headers
}

// Called by Rust once per tick of the reactor with everything its
// connections received: `length` bytes of events in the shared buffer
// (or `overflow` when they did not fit), and the body chunks they refer
// to in a Buffer of their own.
function onBatch(length, overflow, bodies) {
  let buffer = events
  let words = eventWords
  if (overflow !== null) {
    buffer = overflow
    words = new Uint32Array(overflow.buffer, overflow.byteOffset, overflow.length >> 2)
    length = overflow.length
  }
  let offset = 0
  while (offset < length) {
    const word = offset >> 2
    const first = words[word]
    const running = lookup(words[word + 1])
    switch (first & 0xff) {
      case EVENT_HEAD: {
        const meta = words[word + 2]
        const reasonLength = meta >>> 16
        cursor = offset + 12
        const headers = readHeaders(buffer, words, meta & 0xffff)
        const status = first >>> 8
        let statusText
        if (reasonLength !== 0) {
          statusText = buffer.latin1Slice(cursor, cursor + reasonLength)
          cursor = pad(cursor + reasonLength)
        } else {
          statusText = statusTexts[status] ?? ''
        }
        offset = cursor
        if (running !== undefined) {
          const { request } = running
          request.onResponseStarted()
          if (request.onResponseStart(status, headers, running.resume, statusText) === false) pause(running)
        }
        break
      }
      case EVENT_DATA: {
        if (running !== undefined) {
          const start = words[word + 2]
          const chunk = bodies.subarray(start, start + words[word + 3])
          if (running.paused) {
            if (running.backlog === null) running.backlog = [chunk]
            else running.backlog.push(chunk)
          } else if (running.request.onResponseData(chunk) === false) {
            pause(running)
          }
        }
        offset += 16
        break
      }
      case EVENT_END: {
        cursor = offset + 8
        const trailers = readHeaders(buffer, words, first >>> 8)
        offset = cursor
        if (running !== undefined) {
          if (running.paused) {
            if (running.backlog === null) running.backlog = [trailers]
            else running.backlog.push(trailers)
          } else {
            complete(running, trailers)
          }
        }
        break
      }
      case EVENT_ERROR: {
        const meta = words[word + 2]
        const codeEnd = offset + 12 + (meta & 0xffff)
        const messageEnd = codeEnd + (meta >>> 16)
        if (running !== undefined) {
          const code = buffer.latin1Slice(offset + 12, codeEnd)
          const err = makeError(first >>> 8, code, buffer.utf8Slice(codeEnd, messageEnd))
          release(running, err)
          fail(running, err)
        }
        offset = pad(messageEnd)
        break
      }
      case EVENT_DRAIN: {
        if (running !== undefined && running.onDrain !== null) running.onDrain()
        offset += 8
        break
      }
      default:
        throw new Error(`unknown client event ${first & 0xff}`)
    }
  }
}

function shouldSendContentLength(method) {
  return method !== 'GET' && method !== 'HEAD' && method !== 'OPTIONS' && method !== 'TRACE' && method !== 'CONNECT'
}

let extractBody

// Serializes a request for Rust, with the framing rules of undici's
// HTTP/1.1 writer, and starts its body
function send(running, origin) {
  const { request } = running
  const { method, path, host, reset } = request
  let { body, headers, contentLength } = request

  const expectsPayload =
    method === 'PUT' ||
    method === 'POST' ||
    method === 'PATCH' ||
    method === 'QUERY' ||
    method === 'PROPFIND' ||
    method === 'PROPPATCH'

  if (util.isFormDataLike(body)) {
    extractBody ??= require('undici/lib/web/fetch/body.js').extractBody
    const [bodyStream, contentType] = extractBody(body)
    if (request.contentType == null) headers.push('content-type', contentType)
    body = bodyStream.stream
    contentLength = bodyStream.length
  } else if (util.isBlobLike(body) && request.contentType == null && body.type) {
    const contentType = `${body.type}`
    if (!util.isValidHeaderValue(contentType)) {
      throw new InvalidArgumentError('invalid content-type header')
    }
    headers.push('content-type', contentType)
  }

  // Try to read EOF in order to get length
  if (body && typeof body.read === 'function') body.read(0)

  const bodyLength = util.bodyLength(body)
  contentLength = bodyLength ?? contentLength
  if (contentLength === null) contentLength = request.contentLength
  // A user agent SHOULD NOT send a Content-Length header field when the
  // request message does not contain a payload body and the method
  // semantics do not anticipate such a body (RFC 7230 3.3.2)
  if (contentLength === 0 && !expectsPayload) contentLength = null
  if (
    shouldSendContentLength(method) &&
    contentLength > 0 &&
    request.contentLength !== null &&
    request.contentLength !== contentLength
  ) {
    throw new RequestContentLengthMismatchError()
  }

  // `method\npath\n`, then `name\nvalue\n` per header: one string, one write
  let head = `${method}\n${path}\nhost\n${typeof host === 'string' ? host : origin.host}\n`
  head += reset ? 'connection\nclose\n' : 'connection\nkeep-alive\n'
  for (let n = 0; n < headers.length; n += 2) {
    const key = headers[n]
    const value = headers[n + 1]
    if (Array.isArray(value)) {
      for (let i = 0; i < value.length; i++) head += `${key}\n${value[i]}\n`
    } else {
      head += `${key}\n${value}\n`
    }
  }

  const empty = !body || bodyLength === 0
  const fixed = !empty && util.isBuffer(body)
  if (empty) {
    if (contentLength === 0) head += 'content-length\n0\n'
    body = null
  } else if (contentLength !== null) {
    head += `content-length\n${contentLength}\n`
  } else {
    head += 'transfer-encoding\nchunked\n'
  }

  const inline = fixed && body.byteLength <= INLINE_BODY_MAX ? body.byteLength : 0
  const size = REQUEST_WORDS * 4 + pad(head.length) + pad(inline)
  const offset = reserve(size)
  if (offset === -1) throw new InvalidArgumentError('the request headers are too large')

  register(running)
  const { id } = running
  let flags = 0
  if (!empty && inline === 0) flags |= FLAG_STREAM
  if (reset) flags |= FLAG_RESET
  const { headersTimeout, bodyTimeout } = request
  const word = offset >> 2
  commandWords[word] = OP_REQUEST | (flags << 8)
  commandWords[word + 1] = id
  commandWords[word + 2] = origin.id
  commandWords[word + 3] = headersTimeout == null ? DEFAULT_TIMEOUT : Math.min(headersTimeout, 0xfffffffe)
  commandWords[word + 4] = bodyTimeout == null ? DEFAULT_TIMEOUT : Math.min(bodyTimeout, 0xfffffffe)
  commandWords[word + 5] = head.length
  commandWords[word + 6] = inline
  const headOffset = offset + REQUEST_WORDS * 4
  commands.latin1Write(head, headOffset, head.length)
  if (inline !== 0) commands.set(body, headOffset + pad(head.length))
  commandWords[0] = offset + size
  running.agent._started()
  scheduleDrive()

  if (empty) {
    request.onRequestSent()
  } else if (fixed) {
    if (inline === 0) native.clientBody(id, asBuffer(body), true)
    request.onBodySent(body)
    request.onRequestSent()
  } else if (util.isBlobLike(body)) {
    uploadIterable(running, body.stream(), contentLength)
  } else if (util.isStream(body)) {
    uploadStream(running, body, contentLength)
  } else if (util.isIterable(body)) {
    uploadIterable(running, body, contentLength)
  } else {
    abort(running, new InvalidArgumentError('unsupported request body'))
  }
}

function asBuffer(chunk) {
  if (Buffer.isBuffer(chunk)) return chunk
  if (typeof chunk === 'string') return Buffer.from(chunk)
  if (ArrayBuffer.isView(chunk)) return Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
  if (chunk instanceof ArrayBuffer) return Buffer.from(chunk)
  throw new InvalidArgumentError('the request body must yield strings or buffers')
}

// The chunks of a streamed request body, checked against its declared
// length like undici's writer
class Upload {
  constructor(running, contentLength) {
    this.running = running
    this.contentLength = contentLength
    this.written = 0
  }

  // False: wait for the drain event before the next chunk
  write(chunk) {
    const { request, id } = this.running
    const buffer = asBuffer(chunk)
    if (buffer.length === 0) return true
    this.written += buffer.length
    if (this.contentLength !== null && this.written > this.contentLength) {
      throw new RequestContentLengthMismatchError()
    }
    const writable = native.clientBody(id, buffer, false)
    request.onBodySent(buffer)
    return writable
  }

  end() {
    const { request, id } = this.running
    if (this.contentLength !== null && this.written !== this.contentLength) {
      throw new RequestContentLengthMismatchError()
    }
    native.clientBody(id, EMPTY_BUFFER, true)
    request.onRequestSent()
  }
}

function uploadStream(running, body, contentLength) {
  const upload = new Upload(running, contentLength)
  let finished = false

  const onData = (chunk) => {
    if (finished) return
    try {
      if (!upload.write(chunk) && body.pause) body.pause()
    } catch (err) {
      util.destroy(body, err)
    }
  }
  const onEnd = () => finish(null)
  const onClose = () => {
    // 'close' without 'end': the source went away
    if (!finished) queueMicrotask(() => finish(new RequestAbortedError()))
  }
  const finish = (err) => {
    if (finished) return
    finished = true
    running.onDrain = null
    running.stopUpload = null
    body.removeListener('data', onData).removeListener('end', onEnd).removeListener('close', onClose)
    if (!running.registered) {
      // The request is over first: its source is not needed anymore
      util.destroy(body, err ?? undefined)
      return
    }
    if (!err) {
      try {
        upload.end()
        return
      } catch (thrown) {
        err = thrown
      }
    }
    abort(running, err)
    util.destroy(body, err)
  }

  running.onDrain = () => {
    if (!finished && body.resume) body.resume()
  }
  running.stopUpload = finish
  // Its errors reach the request through the listener undici's Request
  // added, which aborts it
  body.on('data', onData).on('end', onEnd).on('close', onClose)
  if (body.resume) body.resume()
}

async function uploadIterable(running, body, contentLength) {
  const upload = new Upload(running, contentLength)
  let waiting = null
  let stopped = false
  const wake = () => {
    const resolve = waiting
    waiting = null
    if (resolve !== null) resolve()
  }
  running.onDrain = wake
  running.stopUpload = () => {
    stopped = true
    wake()
  }
  try {
    for await (const chunk of body) {
      if (stopped) return
      if (!upload.write(chunk)) {
        await new Promise((resolve) => {
          waiting = resolve
        })
        if (stopped) return
      }
    }
    if (stopped) return
    running.onDrain = null
    running.stopUpload = null
    upload.end()
  } catch (err) {
    abort(running, err)
  }
}

function pem(value) {
  if (value == null) return undefined
  return Array.isArray(value) ? value.map(String).join('\n') : String(value)
}

function milliseconds(value, name) {
  if (value == null) return undefined
  if (!Number.isFinite(value) || value < 0) throw new InvalidArgumentError(`invalid ${name}`)
  return Math.min(Math.ceil(value), 0xfffffffe)
}

// An agent collected without close() or destroy() gives its origins (and
// their idle connections) back. Requests in flight keep their agent alive.
const collected = new FinalizationRegistry((ids) => {
  for (const id of ids) native.clientCloseOrigin(id)
})

class Agent extends DispatcherBase {
  #options
  #origins = new Map()
  // The native ids of #origins
  #ids = new Set()
  #running = 0
  #onIdle = null

  constructor(options = {}) {
    if (options === null || typeof options !== 'object') {
      throw new InvalidArgumentError('options must be an object')
    }
    const { connect } = options
    if (connect != null && typeof connect !== 'object') {
      throw new InvalidArgumentError('connect must be an object: custom connectors are not supported')
    }
    const { connections } = options
    if (connections != null && (!Number.isInteger(connections) || connections < 0)) {
      throw new InvalidArgumentError('invalid connections')
    }
    super(options)
    if (!ready) setup()
    collected.register(this, this.#ids, this)
    this.#options = {
      connections: connections ?? 0,
      keepAliveTimeout: milliseconds(options.keepAliveTimeout, 'keepAliveTimeout'),
      keepAliveMaxTimeout: milliseconds(options.keepAliveMaxTimeout, 'keepAliveMaxTimeout'),
      keepAliveTimeoutThreshold: milliseconds(options.keepAliveTimeoutThreshold, 'keepAliveTimeoutThreshold'),
      headersTimeout: milliseconds(options.headersTimeout, 'headersTimeout'),
      bodyTimeout: milliseconds(options.bodyTimeout, 'bodyTimeout'),
      connectTimeout: milliseconds(connect?.timeout ?? options.connectTimeout, 'connectTimeout'),
      socketPath: connect?.socketPath ?? options.socketPath ?? undefined,
      servername: connect?.servername ?? undefined,
      ca: pem(connect?.ca),
      cert: pem(connect?.cert),
      key: pem(connect?.key),
      rejectUnauthorized: connect?.rejectUnauthorized,
    }
  }

  // The native origin (its pool) of a request, opened on first use
  #origin(value) {
    let origin = this.#origins.get(value)
    if (origin !== undefined) return origin
    if (typeof value !== 'string' && !(value instanceof URL)) {
      throw new InvalidArgumentError('opts.origin must be a non-empty string or URL.')
    }
    const key = String(value)
    origin = this.#origins.get(key)
    if (origin !== undefined) return origin

    let url
    try {
      url = new URL(key)
    } catch {
      throw new InvalidArgumentError('invalid origin')
    }
    if (url.protocol !== 'http:' && url.protocol !== 'https:') {
      throw new InvalidArgumentError('Invalid URL protocol: the URL must start with `http:` or `https:`.')
    }
    origin = this.#origins.get(url.origin)
    if (origin === undefined) {
      const secure = url.protocol === 'https:'
      const options = this.#options
      let defaultCa
      if (secure && options.ca === undefined && options.rejectUnauthorized !== false) {
        if (!native.clientHasDefaultRoots()) {
          defaultRoots ??= (tls.getCACertificates?.('default') ?? tls.rootCertificates).join('\n')
          defaultCa = defaultRoots
        }
      }
      let id
      try {
        id = native.clientOrigin({
          ...options,
          // `[::1]` is how a URL spells an IPv6 address
          host: url.hostname.startsWith('[') ? url.hostname.slice(1, -1) : url.hostname,
          port: url.port ? Number(url.port) : secure ? 443 : 80,
          tls: secure,
          defaultCa,
        })
      } catch (err) {
        throw new InvalidArgumentError(err.message)
      }
      origin = { id, host: url.host, url: url.origin }
      this.#ids.add(id)
      this.#origins.set(url.origin, origin)
    }
    this.#origins.set(key, origin)
    return origin
  }

  dispatch(opts, handler) {
    if (!handler || typeof handler !== 'object') {
      throw new InvalidArgumentError('handler must be an object')
    }
    // The handlers of undici <= 7, which Node's built-in fetch() uses
    if (typeof handler.onRequestStart !== 'function') handler = Dispatcher1Wrapper.wrapHandler(handler)
    return super.dispatch(opts, handler)
  }

  [kDispatch](opts, handler) {
    if (opts.upgrade || opts.method === 'CONNECT') {
      throw new NotSupportedError('upgrade and CONNECT requests are not supported by this agent')
    }
    const origin = this.#origin(opts.origin)
    const request = new Request(origin.url, opts, handler)
    const running = new Running(this, request)
    // undici starts a request when it reaches a connection. Here it is in
    // flight from now on: Rust queues it for a connection of its origin.
    try {
      request.onRequestStart(running.abort, null)
      if (!request.aborted) send(running, origin)
    } catch (err) {
      abort(running, err)
    }
    return true
  }

  _started() {
    this.#running++
  }

  _settled() {
    if (--this.#running === 0 && this.#onIdle !== null) {
      const onIdle = this.#onIdle
      this.#onIdle = null
      onIdle()
    }
  }

  // close(): once the requests in flight are done
  [kClose]() {
    if (this.#running === 0) return Promise.resolve()
    return new Promise((resolve) => {
      this.#onIdle = resolve
    })
  }

  // destroy(): the requests in flight fail, the connections close
  [kDestroy](err) {
    if (this.#running > 0) {
      for (const running of slots.slice()) {
        if (running !== undefined && running.agent === this) abort(running, err)
      }
    }
    collected.unregister(this)
    for (const id of this.#ids) native.clientCloseOrigin(id)
    this.#ids.clear()
    this.#origins.clear()
    return Promise.resolve()
  }
}

module.exports = { Agent }
