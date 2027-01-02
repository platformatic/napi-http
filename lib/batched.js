// JavaScript layer for batched EventEmitter API with pull-based binary protocol
const { EventEmitter } = require('events')
const { inspect } = require('util')
const native = require('./index.js')
const { IdMap } = require('./id-map.js')
const { RequestScope } = require('./async-scope.js')

// Binary protocol constants removed - no magic bytes needed since each stream
// only carries one event type (headers or bodies), and events are self-delimiting

// ============================================================================
// String Caches - Avoid repeated string allocations in hot paths
// ============================================================================

// The strings of a request head repeat from one request to the next: the
// method, the URL, the header names and most header values (host,
// user-agent, accept...). Decoding one through buffer.toString() costs
// about as much as the rest of the head together, so the short ones are
// kept in a direct-mapped cache with the bytes they were decoded from. A
// hit is a string whose bytes are the same, all of them, whatever they
// encode: it is what toString() would return again.
//
// Bytes are hashed and compared 4 at a time through a DataView: in JS a
// byte costs about as much as a word, and a loop over the bytes of a
// 14-byte host header costs as much as decoding it.
const CACHED_MAX_LENGTH = 64
// Per slot: the first and the last 4 bytes (they overlap under 8 bytes),
// then the words in between
const CACHED_WORDS = CACHED_MAX_LENGTH / 4

class DecodedStrings {
  // `encoding`: how the bytes are decoded
  constructor(size, encoding = 'utf8') {
    this._encoding = encoding
    this._mask = size - 1
    this._strings = []
    for (let i = 0; i < size; i++) this._strings.push('')
    // 0: empty slot
    this._lengths = new Uint8Array(size)
    this._words = new Int32Array(size * CACHED_WORDS)
  }

  // The `len` bytes of `buffer` at `offset` as a string; `view` is a
  // DataView of the same bytes
  get(buffer, view, offset, len) {
    if (len === 0) return ''
    if (len > CACHED_MAX_LENGTH) return buffer.toString(this._encoding, offset, offset + len)

    let first
    let last
    if (len >= 4) {
      first = view.getInt32(offset, true)
      last = view.getInt32(offset + len - 4, true)
    } else {
      first = buffer[offset]
      if (len > 1) first |= buffer[offset + 1] << 8
      if (len > 2) first |= buffer[offset + 2] << 16
      last = first
    }
    const slot = (Math.imul(first ^ Math.imul(last ^ len, 0x85ebca6b), 0x9e3779b1) >>> 20) & this._mask
    const base = slot * CACHED_WORDS
    const words = this._words

    if (this._lengths[slot] === len && words[base] === first && words[base + 1] === last) {
      let at = base + 2
      let i = 4
      const end = len - 4
      while (i < end && words[at] === view.getInt32(offset + i, true)) {
        i += 4
        at++
      }
      if (i >= end) return this._strings[slot]
    }

    const string = buffer.toString(this._encoding, offset, offset + len)
    this._strings[slot] = string
    this._lengths[slot] = len
    words[base] = first
    words[base + 1] = last
    for (let i = 4, at = base + 2; i < len - 4; i += 4, at++) words[at] = view.getInt32(offset + i, true)
    return string
  }
}

// One cache per kind of string: the URLs of an API with ids in its paths
// do not evict the header names
const methods = new DecodedStrings(16)
const urls = new DecodedStrings(256)
const headerNames = new DecodedStrings(256)
const headerValues = new DecodedStrings(256)
// node:http decodes header values as latin1, one char per byte
const latin1HeaderValues = new DecodedStrings(256, 'latin1')

// Whole heads repeat as well: the requests of a client that polls, of a
// health check, of one service calling another, of a load test. Such a
// head is the same bytes from its method to its last header, so the short
// ones are kept whole, next to what they decoded to: a hit compares the
// bytes once, a word at a time, in place of a lookup per string.
//
// A head is kept the second time it misses in a row: one that never comes
// back (a url with an id, a cookie) costs its hash, not its copy.
const HEAD_MAX_LENGTH = 256
const HEAD_WORDS = HEAD_MAX_LENGTH / 4
const HEAD_SLOTS = 128

class DecodedHeads {
  constructor(size) {
    this._mask = size - 1
    // 0: empty slot
    this._lengths = new Uint16Array(size)
    // Per slot: the words of the head, the last one ending where it ends
    this._words = new Int32Array(size * HEAD_WORDS)
    this.methods = []
    this.urls = []
    // [name, value, name, value...]: copied for each request
    this.headers = []
    for (let i = 0; i < size; i++) {
      this.methods.push('')
      this.urls.push('')
      this.headers.push(null)
    }
    // Whether the head has an Expect header (1), which few have
    this.expects = new Uint8Array(size)
    // Per slot, the hash of the head that missed there last
    this._missed = new Int32Array(size)
    // Of the last find(), for keep()
    this._slot = 0
    this._hash = 0
  }

  // The slot that holds the bytes of `view` from `start` to `end` (a head
  // of 5 to HEAD_MAX_LENGTH bytes, whose url ends at `urlEnd`), or -1
  find(view, start, end, urlEnd) {
    const len = end - start
    const first = view.getInt32(start, true)
    const last = view.getInt32(end - 4, true)
    // Urls differ where they end more than where they start; the 4 bytes
    // are in the buffer whatever the url (an id and flags precede a head)
    const url = view.getInt32(urlEnd - 4, true)
    const hash = Math.imul(first ^ Math.imul(last ^ Math.imul(url ^ len, 0xc2b2ae35), 0x85ebca6b), 0x9e3779b1)
    const slot = (hash >>> 20) & this._mask
    this._slot = slot
    this._hash = hash
    if (this._lengths[slot] !== len) return -1

    const words = this._words
    let at = slot * HEAD_WORDS
    const stop = end - 4
    for (let i = start; i < stop; i += 4, at++) {
      if (words[at] !== view.getInt32(i, true)) return -1
    }
    return words[at] === last ? slot : -1
  }

  // After a find() that missed: what the head decoded to
  keep(view, start, end, method, url, rawHeaders, expects) {
    const slot = this._slot
    if (this._missed[slot] !== this._hash) {
      this._missed[slot] = this._hash
      return
    }
    const words = this._words
    let at = slot * HEAD_WORDS
    const stop = end - 4
    for (let i = start; i < stop; i += 4, at++) words[at] = view.getInt32(i, true)
    words[at] = view.getInt32(stop, true)
    this._lengths[slot] = end - start
    this.methods[slot] = method
    this.urls[slot] = url
    this.headers[slot] = rawHeaders.slice()
    this.expects[slot] = expects ? 1 : 0
  }
}

// Per encoding of the header values (see HeaderParser)
const utf8Heads = new DecodedHeads(HEAD_SLOTS)
let latin1Heads = null

// Where the head that starts at `offset` (its method's length) ends, or -1
// if `length` bytes do not hold all of it
function requestHeadEnd(view, offset, length) {
  if (offset + 1 > length) return -1
  offset += 1 + view.getUint8(offset)
  if (offset + 2 > length) return -1
  offset += 2 + view.getUint16(offset, true)
  if (offset + 2 > length) return -1
  const headerCount = view.getUint16(offset, true)
  offset += 2
  for (let j = 0; j < headerCount; j++) {
    if (offset + 1 > length) return -1
    offset += 1 + view.getUint8(offset)
    if (offset + 2 > length) return -1
    offset += 2 + view.getUint16(offset, true)
  }
  return offset <= length ? offset : -1
}

// The strings of a response repeat too: header names, most header values
// (content types, cache policies...), small fixed bodies. Writing one
// costs a call into C++, or a loop over its chars, which is worth the call
// from a dozen chars on. So the bytes of the short ASCII ones are kept,
// 4 to a word, next to the string they encode: a hit is that same string
// again, and is written a word at a time.
const ENCODED_MIN_LENGTH = 8
const ENCODED_SIZE = 256
const encodedStrings = []
for (let i = 0; i < ENCODED_SIZE; i++) encodedStrings.push('')
const encodedWords = new Int32Array(ENCODED_SIZE * CACHED_WORDS)

// Writes `string` as UTF-8 at `offset` of `buffer`, of which `view` is a
// DataView, and returns how many bytes that took. The buffer must have
// room for 3 bytes per char: whole words are written, up to 3 bytes past
// the string's end (4 chars or more leave room for them).
function writeString(buffer, view, string, offset) {
  const length = string.length
  if (length < ENCODED_MIN_LENGTH) {
    // Too short for the cache to pay: byte by byte
    let i = 0
    for (; i < length; i++) {
      const code = string.charCodeAt(i)
      if (code > 127) break
      buffer[offset + i] = code
    }
    return i === length ? length : buffer.utf8Write(string, offset)
  }
  if (length > CACHED_MAX_LENGTH) return buffer.utf8Write(string, offset)

  const key =
    string.charCodeAt(0) ^
    (string.charCodeAt(length >> 1) << 8) ^
    (string.charCodeAt(length - 1) << 16) ^
    (length << 24)
  const slot = (Math.imul(key, 0x9e3779b1) >>> 20) & (ENCODED_SIZE - 1)
  const base = slot * CACHED_WORDS
  if (encodedStrings[slot] === string) {
    // Only ASCII strings are kept: a byte per char
    for (let i = 0, at = base; i < length; i += 4, at++) view.setInt32(offset + i, encodedWords[at], true)
    return length
  }

  const written = buffer.utf8Write(string, offset)
  if (written === length) {
    // As many bytes as chars: ASCII
    encodedStrings[slot] = string
    for (let i = 0, at = base; i < length; i += 4, at++) encodedWords[at] = view.getInt32(offset + i, true)
  }
  return written
}

// writeString() for a string sent as latin1, a byte per char, like node:http
// writes heads: its ASCII strings are the same bytes either way, and share
// the cache. The buffer must have room for 3 bytes more than the string.
function writeLatin1(buffer, view, string, offset) {
  const length = string.length
  if (length < ENCODED_MIN_LENGTH) {
    let i = 0
    for (; i < length; i++) {
      const code = string.charCodeAt(i)
      if (code > 127) break
      buffer[offset + i] = code
    }
    if (i !== length) buffer.latin1Write(string, offset)
    return length
  }
  if (length <= CACHED_MAX_LENGTH) {
    const key =
      string.charCodeAt(0) ^
      (string.charCodeAt(length >> 1) << 8) ^
      (string.charCodeAt(length - 1) << 16) ^
      (length << 24)
    const slot = (Math.imul(key, 0x9e3779b1) >>> 20) & (ENCODED_SIZE - 1)
    const base = slot * CACHED_WORDS
    if (encodedStrings[slot] === string) {
      for (let i = 0, at = base; i < length; i += 4, at++) view.setInt32(offset + i, encodedWords[at], true)
      return length
    }
    let ascii = true
    for (let i = 0; i < length; i++) {
      if (string.charCodeAt(i) > 127) {
        ascii = false
        break
      }
    }
    if (ascii) {
      buffer.latin1Write(string, offset)
      encodedStrings[slot] = string
      for (let i = 0, at = base; i < length; i += 4, at++) encodedWords[at] = view.getInt32(offset + i, true)
      return length
    }
  }
  buffer.latin1Write(string, offset)
  return length
}

// Ids are 64 bits on the wire and at most 2^53 in practice: two 32-bit
// reads, without a BigInt per id
function readId(view, offset) {
  return view.getUint32(offset, true) + view.getUint32(offset + 4, true) * 4294967296
}

function writeId(view, offset, id) {
  // The serializers are exported: a caller may still pass a BigInt
  if (typeof id === 'bigint') {
    view.setBigUint64(offset, id, true)
    return
  }
  view.setUint32(offset, id >>> 0, true)
  view.setUint32(offset + 4, Math.floor(id / 4294967296), true)
}

// Response header names as the handler wrote them → lowercase. The same
// few names come back for every response, and a lowercased copy would be a
// new string each time (to allocate, and to look up in V8's string table
// before it can be a property name).
const LOWER_CASE_NAMES_MAX = 1024
const lowerCaseNames = new Map()
// In front of the map, the names asked for last: a slot per name, by its
// length and three of its chars. Handlers write their names as literals,
// so a hit is the same string again, without hashing it for the map.
const LOWER_CASE_RECENT = 256
const recentNames = []
const recentLowerCase = []
for (let i = 0; i < LOWER_CASE_RECENT; i++) {
  recentNames.push('')
  recentLowerCase.push('')
}

function lowerCaseName(name) {
  const length = name.length
  if (length === 0) return name
  const key =
    name.charCodeAt(0) ^ (name.charCodeAt(length >> 1) << 8) ^ (name.charCodeAt(length - 1) << 16) ^ (length << 24)
  const slot = (Math.imul(key, 0x9e3779b1) >>> 20) & (LOWER_CASE_RECENT - 1)
  if (recentNames[slot] === name) return recentLowerCase[slot]

  let lower = lowerCaseNames.get(name)
  if (lower === undefined) {
    lower = name.toLowerCase()
    if (lowerCaseNames.size < LOWER_CASE_NAMES_MAX) lowerCaseNames.set(name, lower)
  }
  recentNames[slot] = name
  recentLowerCase[slot] = lower
  return lower
}

// What a Response was given last, a slot per header name (by the name's
// length and three of its chars, as above): the name, its lowercase, and
// the value that was set with it. A handler sets the same few headers for
// every response, most of them to the same values: a name and a value
// that are in their slot were checked before, and setHeader() finds that
// out with two compares. A slot starts with what no name equals (null),
// and with a value that is one, and needs no check (the empty string):
// whatever else a handler passes for a value is looked at.
const checkedNames = []
const checkedLowerCase = []
const checkedValues = []
for (let i = 0; i < LOWER_CASE_RECENT; i++) {
  checkedNames.push(null)
  checkedLowerCase.push('')
  checkedValues.push('')
}

// The slot of a header name, a string
function headerSlot(name) {
  const length = name.length
  const key =
    name.charCodeAt(0) ^ (name.charCodeAt(length >> 1) << 8) ^ (name.charCodeAt(length - 1) << 16) ^ (length << 24)
  return (Math.imul(key, 0x9e3779b1) >>> 20) & (LOWER_CASE_RECENT - 1)
}

// What a header name is made of: the chars of a token (RFC 9110)
const TOKEN = /^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$/
// What a header value cannot hold: the control characters, but for the
// tab. A line break in a value would be the start of a header of its own.
// The chars above ASCII are sent as UTF-8.
// eslint-disable-next-line no-control-regex
const NOT_IN_A_VALUE = /[\x00-\x08\x0a-\x1f\x7f]/

// The errors of node:http for a header that cannot be sent
function headerError(code, message) {
  const error = new TypeError(message)
  error.code = code
  return error
}

// Throws for what is no name of a response header, as node:http does (a
// name hyper would leave out of the response without a word), and for a
// name the transport cannot carry
function checkHeaderName(name) {
  if (typeof name !== 'string' || !TOKEN.test(name)) {
    throw headerError('ERR_INVALID_HTTP_TOKEN', `Header name must be a valid HTTP token ["${String(name)}"]`)
  }
  if (name.length > MAX_HEADER_NAME_LENGTH) throw nameTooLong(name.length)
}

// A name of a response header that is not in its slot (`slot`, for a
// string): checked, and kept there with its lowercase, which is returned.
// Throws for a name that cannot be sent.
function newHeaderName(name, slot) {
  checkHeaderName(name)
  const lower = lowerCaseName(name)
  checkedNames[slot] = name
  checkedLowerCase[slot] = lower
  return lower
}

// The longest value that is kept in a slot
const CHECKED_VALUE_MAX = 256
// Shorter ones cost less to check a char at a time than with the RegExp
const CHECKED_VALUE_LOOP = 8

function invalidValue(name) {
  return headerError('ERR_INVALID_CHAR', `Invalid character in header content ["${name}"]`)
}

// A value of the response header `name` that is not in the name's slot:
// checked, and kept there if it is a string of a usual length. Returns it
// as a string. Throws for one that cannot be sent, as node:http does
// (hyper would leave its header out of the response without a word).
function newHeaderValue(name, value, slot) {
  if (typeof value !== 'string') {
    if (value === undefined) {
      throw headerError('ERR_HTTP_INVALID_HEADER_VALUE', `Invalid value "undefined" for header "${name}"`)
    }
    value = String(value)
  }
  const length = value.length
  if (length < CHECKED_VALUE_LOOP) {
    for (let i = 0; i < length; i++) {
      const code = value.charCodeAt(i)
      if (code < 32 ? code !== 9 : code === 127) throw invalidValue(name)
    }
  } else if (NOT_IN_A_VALUE.test(value)) throw invalidValue(name)
  if (length <= CHECKED_VALUE_MAX) checkedValues[slot] = value
  return value
}

// The request headers node:http keeps one value of, the first: a second
// one is a mistake or an attempt to have two parties read two things
// (matchKnownFields() in lib/_http_incoming.js)
const SINGLE_VALUE_HEADERS = new Set([
  'age',
  'authorization',
  'content-length',
  'content-type',
  'etag',
  'expires',
  'from',
  'host',
  'if-modified-since',
  'if-unmodified-since',
  'last-modified',
  'location',
  'max-forwards',
  'proxy-authorization',
  'referer',
  'retry-after',
  'server',
  'user-agent',
])

// One more value of a request header that `headers` has already, as
// node:http has it: the first value of some, every value of the others
function addHeaderValue(headers, name, value) {
  if (SINGLE_VALUE_HEADERS.has(name)) return
  headers[name] += (name === 'cookie' ? '; ' : ', ') + value
}

// High-resolution timer for time-based yielding and histograms
const { performance, createHistogram } = require('perf_hooks')

// Shared zero-length buffer for exchange calls with nothing to deliver
const EMPTY_BUFFER = Buffer.alloc(0)

function resolveOnNextTick(resolve) {
  process.nextTick(resolve)
}

// Note: Previous promise-based loop helpers (nextTickPromise, setImmediatePromise)
// have been replaced with callback-based patterns using setImmediate directly,
// eliminating Promise/microtask overhead from the hot path.

// ============================================================================
// Default Server Options (centralized configuration)
// ============================================================================
// These defaults are applied in JavaScript and passed to the native layer.
// All values are tuned for high-performance HTTP serving.

const DEFAULT_OPTIONS = {
  // Request Headers (Rust → JS)
  requestHeadersBufferSize: 128 * 1024,
  requestHeadersBatchMinBytes: 8 * 1024,
  requestHeadersBatchMaxWaitUs: 50,

  // Request Bodies (Rust → JS)
  requestBodiesBufferSize: 256 * 1024,
  requestBodiesBatchMinBytes: 8 * 1024,
  requestBodiesBatchMaxWaitUs: 75,

  // Response Headers (JS → Rust)
  responseHeadersBufferSize: 128 * 1024,
  responseHeadersBatchMinBytes: 1024,
  responseHeadersBatchMaxWaitUs: 30,

  // Response Bodies (JS → Rust)
  responseBodiesBufferSize: 256 * 1024,
  responseBodiesBatchMinBytes: 8 * 1024,
  responseBodiesBatchMaxWaitUs: 80,

  // Unused since streamed response bodies go through unbounded channels;
  // still accepted for compatibility
  bodyBufferSize: 16 * 1024,

  // Independent request stream pairs (Rust → JS); connections round-robin
  // across shards so multiple native read round trips overlap. On small
  // machines 1 is best (bigger batches amortize better); raise on many-core
  // hosts where the tokio side has headroom.
  shards: 1,

  // Stats collection (opt-in for performance - hrtime.bigint() has overhead)
  collectStats: false,

  // Production limits
  requestTimeoutMs: 60_000, // handler response deadline; 503 + close after (0 disables)
  headersTimeoutMs: 60_000, // request-head arrival deadline, also caps idle keep-alive (0 disables)
  maxHeaderSize: 16 * 1024, // max request head bytes (min 8192)
  maxBodyBytes: 0, // max request body bytes; 413 + close over it (0 = unlimited)
}

// ============================================================================
// Batch Statistics using Node.js built-in Histogram API
// ============================================================================
// Tracks timing and size distributions to help tune batching parameters.
// Uses perf_hooks.createHistogram() for efficient HDR histogram implementation.

/**
 * Collection of histograms for batch performance analysis.
 * Tracks both request (Rust → JS) and response (JS → Rust) batching.
 * Uses Node.js built-in createHistogram() from perf_hooks.
 */
class BatchStats {
  constructor(options = {}) {
    // Request Headers batch histograms (Rust → JS via readHeaders)
    this.requestHeadersReadTime = createHistogram() // Time to read headers (ns)
    this.requestHeadersWaitTime = createHistogram() // Wait time between reads (ns)
    this.requestHeadersBatchSize = createHistogram() // Batch size in bytes
    this.requestHeadersBatchEvents = createHistogram() // Event count per batch

    // Request Bodies batch histograms (Rust → JS via readBodies)
    this.requestBodiesReadTime = createHistogram() // Time to read bodies (ns)
    this.requestBodiesWaitTime = createHistogram() // Wait time between reads (ns)
    this.requestBodiesBatchSize = createHistogram() // Batch size in bytes
    this.requestBodiesBatchEvents = createHistogram() // Event count per batch

    // Response Headers batch histograms (JS → Rust via writeResponses)
    this.responseHeadersFlushTime = createHistogram() // Time to flush (ns)
    this.responseHeadersBatchSize = createHistogram() // Batch size in bytes
    this.responseHeadersBatchEvents = createHistogram() // Event count per batch
    this.responseHeadersWaitTime = createHistogram() // Wait time before flush (ns)

    // Response Bodies batch histograms (JS → Rust via writeResponses)
    this.responseBodiesFlushTime = createHistogram() // Time to flush (ns)
    this.responseBodiesBatchSize = createHistogram() // Batch size in bytes
    this.responseBodiesBatchEvents = createHistogram() // Event count per batch
    this.responseBodiesWaitTime = createHistogram() // Wait time before flush (ns)

    // Flush/read trigger tracking - count how often each trigger fires (per stream)
    // For requests (Rust → JS), we infer trigger based on batch size vs threshold
    // For responses (JS → Rust), we track based on batch size at flush time
    this.flushTriggers = {
      requestHeaders: { sizeThreshold: 0, timeThreshold: 0, total: 0 },
      requestBodies: { sizeThreshold: 0, timeThreshold: 0, total: 0 },
      responseHeaders: { sizeThreshold: 0, timeThreshold: 0, total: 0 },
      responseBodies: { sizeThreshold: 0, timeThreshold: 0, total: 0 },
    }

    // Store thresholds for reference
    this.thresholds = {
      requestHeadersBatchMinBytes: options.requestHeadersBatchMinBytes ?? DEFAULT_OPTIONS.requestHeadersBatchMinBytes,
      requestHeadersBatchMaxWaitUs:
        options.requestHeadersBatchMaxWaitUs ?? DEFAULT_OPTIONS.requestHeadersBatchMaxWaitUs,
      requestBodiesBatchMinBytes: options.requestBodiesBatchMinBytes ?? DEFAULT_OPTIONS.requestBodiesBatchMinBytes,
      requestBodiesBatchMaxWaitUs: options.requestBodiesBatchMaxWaitUs ?? DEFAULT_OPTIONS.requestBodiesBatchMaxWaitUs,
      responseHeadersBatchMinBytes:
        options.responseHeadersBatchMinBytes ?? DEFAULT_OPTIONS.responseHeadersBatchMinBytes,
      responseHeadersBatchMaxWaitUs:
        options.responseHeadersBatchMaxWaitUs ?? DEFAULT_OPTIONS.responseHeadersBatchMaxWaitUs,
      responseBodiesBatchMinBytes: options.responseBodiesBatchMinBytes ?? DEFAULT_OPTIONS.responseBodiesBatchMinBytes,
      responseBodiesBatchMaxWaitUs:
        options.responseBodiesBatchMaxWaitUs ?? DEFAULT_OPTIONS.responseBodiesBatchMaxWaitUs,
    }
  }

  /**
   * Helper to extract stats from a Node.js histogram.
   * Converts nanoseconds to microseconds for timing histograms.
   */
  _histogramStats(histogram, isNanoseconds = false) {
    const divisor = isNanoseconds ? 1000 : 1 // ns -> µs
    return {
      count: histogram.count,
      min: histogram.min / divisor,
      max: histogram.max / divisor,
      mean: histogram.mean / divisor,
      stddev: histogram.stddev / divisor,
      p50: histogram.percentile(50) / divisor,
      p90: histogram.percentile(90) / divisor,
      p99: histogram.percentile(99) / divisor,
    }
  }

  /**
   * Get all stats as a plain object for logging/analysis.
   */
  getStats() {
    return {
      thresholds: { ...this.thresholds },
      requestHeaders: {
        readTime: this._histogramStats(this.requestHeadersReadTime, true),
        waitTime: this._histogramStats(this.requestHeadersWaitTime, true),
        size: this._histogramStats(this.requestHeadersBatchSize),
        events: this._histogramStats(this.requestHeadersBatchEvents),
      },
      requestBodies: {
        readTime: this._histogramStats(this.requestBodiesReadTime, true),
        waitTime: this._histogramStats(this.requestBodiesWaitTime, true),
        size: this._histogramStats(this.requestBodiesBatchSize),
        events: this._histogramStats(this.requestBodiesBatchEvents),
      },
      responseHeaders: {
        flushTime: this._histogramStats(this.responseHeadersFlushTime, true),
        size: this._histogramStats(this.responseHeadersBatchSize),
        events: this._histogramStats(this.responseHeadersBatchEvents),
        waitTime: this._histogramStats(this.responseHeadersWaitTime, true),
      },
      responseBodies: {
        flushTime: this._histogramStats(this.responseBodiesFlushTime, true),
        size: this._histogramStats(this.responseBodiesBatchSize),
        events: this._histogramStats(this.responseBodiesBatchEvents),
        waitTime: this._histogramStats(this.responseBodiesWaitTime, true),
      },
      flushTriggers: {
        requestHeaders: { ...this.flushTriggers.requestHeaders },
        requestBodies: { ...this.flushTriggers.requestBodies },
        responseHeaders: { ...this.flushTriggers.responseHeaders },
        responseBodies: { ...this.flushTriggers.responseBodies },
      },
    }
  }

  /**
   * Get a human-readable summary for logging.
   */
  getSummary() {
    const stats = this.getStats()
    const lines = []

    lines.push('=== Batch Statistics Summary ===')
    lines.push('')
    lines.push('Thresholds:')
    lines.push(
      `  Request Headers:  ${stats.thresholds.requestHeadersBatchMinBytes} bytes / ${stats.thresholds.requestHeadersBatchMaxWaitUs}µs`,
    )
    lines.push(
      `  Request Bodies:   ${stats.thresholds.requestBodiesBatchMinBytes} bytes / ${stats.thresholds.requestBodiesBatchMaxWaitUs}µs`,
    )
    lines.push(
      `  Response Headers: ${stats.thresholds.responseHeadersBatchMinBytes} bytes / ${stats.thresholds.responseHeadersBatchMaxWaitUs}µs`,
    )
    lines.push(
      `  Response Bodies:  ${stats.thresholds.responseBodiesBatchMinBytes} bytes / ${stats.thresholds.responseBodiesBatchMaxWaitUs}µs`,
    )
    lines.push('')

    // Request Headers batch stats
    const reqH = stats.requestHeaders
    lines.push('Request Headers Batches (Rust → JS):')
    lines.push(`  Read calls: ${reqH.readTime.count}`)
    if (reqH.readTime.count > 0) {
      lines.push(
        `  Read time:  mean=${reqH.readTime.mean.toFixed(1)}µs, p50=${reqH.readTime.p50.toFixed(1)}µs, p99=${reqH.readTime.p99.toFixed(1)}µs`,
      )
      lines.push(
        `  Wait time:  mean=${reqH.waitTime.mean.toFixed(1)}µs, p50=${reqH.waitTime.p50.toFixed(1)}µs, p99=${reqH.waitTime.p99.toFixed(1)}µs`,
      )
      lines.push(`  Batch size: mean=${reqH.size.mean.toFixed(0)} bytes, min=${reqH.size.min}, max=${reqH.size.max}`)
      lines.push(`  Events:     mean=${reqH.events.mean.toFixed(1)}, min=${reqH.events.min}, max=${reqH.events.max}`)
    }
    lines.push('')

    // Request Bodies batch stats
    const reqB = stats.requestBodies
    lines.push('Request Bodies Batches (Rust → JS):')
    lines.push(`  Read calls: ${reqB.readTime.count}`)
    if (reqB.readTime.count > 0) {
      lines.push(
        `  Read time:  mean=${reqB.readTime.mean.toFixed(1)}µs, p50=${reqB.readTime.p50.toFixed(1)}µs, p99=${reqB.readTime.p99.toFixed(1)}µs`,
      )
      lines.push(
        `  Wait time:  mean=${reqB.waitTime.mean.toFixed(1)}µs, p50=${reqB.waitTime.p50.toFixed(1)}µs, p99=${reqB.waitTime.p99.toFixed(1)}µs`,
      )
      lines.push(`  Batch size: mean=${reqB.size.mean.toFixed(0)} bytes, min=${reqB.size.min}, max=${reqB.size.max}`)
      lines.push(`  Events:     mean=${reqB.events.mean.toFixed(1)}, min=${reqB.events.min}, max=${reqB.events.max}`)
    }
    lines.push('')

    // Response Headers batch stats
    const resH = stats.responseHeaders
    lines.push('Response Headers Batches (JS → Rust):')
    lines.push(`  Flush calls: ${resH.flushTime.count}`)
    if (resH.flushTime.count > 0) {
      lines.push(
        `  Flush time:  mean=${resH.flushTime.mean.toFixed(1)}µs, p50=${resH.flushTime.p50.toFixed(1)}µs, p99=${resH.flushTime.p99.toFixed(1)}µs`,
      )
      lines.push(`  Batch size:  mean=${resH.size.mean.toFixed(0)} bytes, min=${resH.size.min}, max=${resH.size.max}`)
      lines.push(`  Events:      mean=${resH.events.mean.toFixed(1)}, min=${resH.events.min}, max=${resH.events.max}`)
      lines.push(
        `  Wait time:   mean=${resH.waitTime.mean.toFixed(1)}µs, p50=${resH.waitTime.p50.toFixed(1)}µs, p99=${resH.waitTime.p99.toFixed(1)}µs`,
      )
    }
    lines.push('')

    // Response Bodies batch stats
    const resB = stats.responseBodies
    lines.push('Response Bodies Batches (JS → Rust):')
    lines.push(`  Flush calls: ${resB.flushTime.count}`)
    if (resB.flushTime.count > 0) {
      lines.push(
        `  Flush time:  mean=${resB.flushTime.mean.toFixed(1)}µs, p50=${resB.flushTime.p50.toFixed(1)}µs, p99=${resB.flushTime.p99.toFixed(1)}µs`,
      )
      lines.push(`  Batch size:  mean=${resB.size.mean.toFixed(0)} bytes, min=${resB.size.min}, max=${resB.size.max}`)
      lines.push(`  Events:      mean=${resB.events.mean.toFixed(1)}, min=${resB.events.min}, max=${resB.events.max}`)
      lines.push(
        `  Wait time:   mean=${resB.waitTime.mean.toFixed(1)}µs, p50=${resB.waitTime.p50.toFixed(1)}µs, p99=${resB.waitTime.p99.toFixed(1)}µs`,
      )
    }
    lines.push('')

    // Read/flush triggers - request (Rust → JS)
    const reqHTriggers = stats.flushTriggers.requestHeaders
    if (reqHTriggers.total > 0) {
      const sizePct = ((100 * reqHTriggers.sizeThreshold) / reqHTriggers.total).toFixed(1)
      const timePct = ((100 * reqHTriggers.timeThreshold) / reqHTriggers.total).toFixed(1)
      lines.push('Request Headers Read Triggers:')
      lines.push(`  Size threshold: ${reqHTriggers.sizeThreshold} (${sizePct}%)`)
      lines.push(`  Time threshold: ${reqHTriggers.timeThreshold} (${timePct}%)`)
      lines.push(`  Total reads:    ${reqHTriggers.total}`)
      lines.push('')
    }

    const reqBTriggers = stats.flushTriggers.requestBodies
    if (reqBTriggers.total > 0) {
      const sizePct = ((100 * reqBTriggers.sizeThreshold) / reqBTriggers.total).toFixed(1)
      const timePct = ((100 * reqBTriggers.timeThreshold) / reqBTriggers.total).toFixed(1)
      lines.push('Request Bodies Read Triggers:')
      lines.push(`  Size threshold: ${reqBTriggers.sizeThreshold} (${sizePct}%)`)
      lines.push(`  Time threshold: ${reqBTriggers.timeThreshold} (${timePct}%)`)
      lines.push(`  Total reads:    ${reqBTriggers.total}`)
      lines.push('')
    }

    // Flush triggers - response (JS → Rust)
    const hTriggers = stats.flushTriggers.responseHeaders
    if (hTriggers.total > 0) {
      const sizePct = ((100 * hTriggers.sizeThreshold) / hTriggers.total).toFixed(1)
      const timePct = ((100 * hTriggers.timeThreshold) / hTriggers.total).toFixed(1)
      lines.push('Response Headers Flush Triggers:')
      lines.push(`  Size threshold: ${hTriggers.sizeThreshold} (${sizePct}%)`)
      lines.push(`  Time threshold: ${hTriggers.timeThreshold} (${timePct}%)`)
      lines.push(`  Total flushes:  ${hTriggers.total}`)
      lines.push('')
    }

    const bTriggers = stats.flushTriggers.responseBodies
    if (bTriggers.total > 0) {
      const sizePct = ((100 * bTriggers.sizeThreshold) / bTriggers.total).toFixed(1)
      const timePct = ((100 * bTriggers.timeThreshold) / bTriggers.total).toFixed(1)
      lines.push('Response Bodies Flush Triggers:')
      lines.push(`  Size threshold: ${bTriggers.sizeThreshold} (${sizePct}%)`)
      lines.push(`  Time threshold: ${bTriggers.timeThreshold} (${timePct}%)`)
      lines.push(`  Total flushes:  ${bTriggers.total}`)
    }
    lines.push('')

    return lines.join('\n')
  }

  reset() {
    // Request Headers histograms
    this.requestHeadersReadTime.reset()
    this.requestHeadersWaitTime.reset()
    this.requestHeadersBatchSize.reset()
    this.requestHeadersBatchEvents.reset()

    // Request Bodies histograms
    this.requestBodiesReadTime.reset()
    this.requestBodiesWaitTime.reset()
    this.requestBodiesBatchSize.reset()
    this.requestBodiesBatchEvents.reset()

    // Response Headers histograms
    this.responseHeadersFlushTime.reset()
    this.responseHeadersBatchSize.reset()
    this.responseHeadersBatchEvents.reset()
    this.responseHeadersWaitTime.reset()

    // Response Bodies histograms
    this.responseBodiesFlushTime.reset()
    this.responseBodiesBatchSize.reset()
    this.responseBodiesBatchEvents.reset()
    this.responseBodiesWaitTime.reset()

    // Flush/read triggers
    this.flushTriggers.requestHeaders.sizeThreshold = 0
    this.flushTriggers.requestHeaders.timeThreshold = 0
    this.flushTriggers.requestHeaders.total = 0
    this.flushTriggers.requestBodies.sizeThreshold = 0
    this.flushTriggers.requestBodies.timeThreshold = 0
    this.flushTriggers.requestBodies.total = 0
    this.flushTriggers.responseHeaders.sizeThreshold = 0
    this.flushTriggers.responseHeaders.timeThreshold = 0
    this.flushTriggers.responseHeaders.total = 0
    this.flushTriggers.responseBodies.sizeThreshold = 0
    this.flushTriggers.responseBodies.timeThreshold = 0
    this.flushTriggers.responseBodies.total = 0
  }
}

// Request class that wraps events as EventEmitter
// The headers of a response before its first one is set: never written to
const NO_HEADERS = []

// Request and Response are EventEmitters that skip EventEmitter's
// constructor: it makes a listener table ({ __proto__: null }, which V8
// cannot allocate inline) for every request and every response, used or
// not, and the two cost a tenth of a hello world's JS. EventEmitter's
// methods make the table themselves when the first listener is added, and
// take a missing one for an empty one, so the classes get its prototype
// (see lazyEventEmitter) and declare its fields empty.
function lazyEventEmitter(constructor) {
  Object.setPrototypeOf(constructor.prototype, EventEmitter.prototype)
  Object.setPrototypeOf(constructor, EventEmitter)
}

class Request {
  // `sharedHeaders`: `rawHeaders` is an array other requests have too (the
  // head repeats, see DecodedHeads), to be copied before anyone changes it
  constructor(id, method, url, rawHeaders, httpVersion = '1.1', sharedHeaders = false) {
    this._events = undefined
    this._eventsCount = 0
    this._maxListeners = undefined
    this._id = id
    this.method = method
    this.url = url
    // A flat array like Node.js: ['name', 'value', 'name2', 'value2']
    this._rawHeaders = rawHeaders || NO_HEADERS
    this._sharedHeaders = rawHeaders ? sharedHeaders : true
    this._headers = null // Cached converted headers object
    this.httpVersion = httpVersion
    this._ended = false
    // Its Response (see Server._handleRequestStart)
    this._response = null
  }

  // The request's own array: a handler may change it. Most never ask for
  // it, and a request whose head repeats is then made without one.
  get rawHeaders() {
    if (this._sharedHeaders) {
      this._rawHeaders = this._rawHeaders.slice()
      this._sharedHeaders = false
    }
    return this._rawHeaders
  }

  set rawHeaders(rawHeaders) {
    this._rawHeaders = rawHeaders
    this._sharedHeaders = false
  }

  // Lazy conversion of headers - only done once, only when accessed.
  // A header that comes more than once is what node:http makes of it (see
  // addHeaderValue).
  get headers() {
    if (this._headers === null) {
      // Convert flat rawHeaders array to object
      const rawHeaders = this._rawHeaders
      const headers = {}
      // The names so far, each as one bit of 32: a name whose bit is not
      // set is new, and is not looked up in the object first
      let seen = 0
      for (let i = 0; i < rawHeaders.length; i += 2) {
        const name = rawHeaders[i]
        const length = name.length
        const bit = 1 << ((name.charCodeAt(0) + (name.charCodeAt(length - 1) << 2) + length) & 31)
        // A string: a value of this request, not what every object has
        // under names like `constructor`
        if ((seen & bit) !== 0 && typeof headers[name] === 'string') {
          addHeaderValue(headers, name, rawHeaders[i + 1])
          continue
        }
        seen |= bit
        headers[name] = rawHeaders[i + 1]
      }
      this._headers = headers
    }
    return this._headers
  }
}

lazyEventEmitter(Request)

// Response class that wraps native sendResponse with streaming support
class Response {
  constructor(id, server) {
    this._events = undefined
    this._eventsCount = 0
    this._maxListeners = undefined
    this._id = id
    this._server = server // Reference to server for queueing
    this._statusCode = 200
    // [name, value, name, value...], names in lowercase: see setHeader
    this._headers = NO_HEADERS
    this._headersSent = false
    this._ended = false
    // Back-pressure (see Server._wrote): the bytes written that are not
    // known to be sent, and how many of them a mark is out for
    this._buffered = 0
    this._marked = 0
  }

  get writableHighWaterMark() {
    return RESPONSE_HIGH_WATER_MARK
  }

  // What the transport has no room for yet (see Server._wrote)
  get writableLength() {
    return this._buffered > RESPONSE_WINDOW ? this._buffered - RESPONSE_WINDOW : 0
  }

  get writableNeedDrain() {
    return !this._ended && this._buffered >= RESPONSE_WINDOW + RESPONSE_HIGH_WATER_MARK
  }

  // The transport has room again after write() returned false
  _drained() {
    if (!this._ended && this._eventsCount > 0) this.emit('drain')
  }

  set statusCode(code) {
    if (this._headersSent) {
      throw new Error('Cannot set status code after headers have been sent')
    }
    if (!Number.isInteger(code) || code < 100 || code > 999) {
      throw new RangeError(`Invalid status code: ${code}. Status code must be an integer in [100, 999].`)
    }
    this._statusCode = code
  }

  get statusCode() {
    return this._statusCode
  }

  // The headers are a flat list, searched from the start: a response has
  // a handful, and a list is cheaper to fill and to serialize than an
  // object keyed by names that differ from one call to the next (which V8
  // stores and loads through its slowest, megamorphic, path).
  setHeader(name, value) {
    if (this._headersSent) {
      throw new Error('Cannot set headers after they have been sent')
    }
    // Checked here, where the handler can hear of it, like on node:http:
    // unless the name and the value are the ones it set last (see
    // checkedNames)
    let slot = 0
    const lower =
      typeof name === 'string' && checkedNames[(slot = headerSlot(name))] === name
        ? checkedLowerCase[slot]
        : newHeaderName(name, slot)
    const string =
      checkedValues[slot] === value
        ? value
        : // Digits, a sign, a dot, an exponent, Infinity or NaN
          typeof value === 'number'
          ? String(value)
          : newHeaderValue(lower, value, slot)
    const headers = this._headers
    if (headers === NO_HEADERS) {
      this._headers = [lower, string]
      return
    }
    for (let i = 0; i < headers.length; i += 2) {
      if (headers[i] === lower) {
        // Replaced where it is
        headers[i + 1] = string
        return
      }
    }
    // As many as a response can have (see MAX_RESPONSE_HEADERS)
    if (headers.length >= MAX_RESPONSE_HEADERS * 2) throw tooManyHeaders((headers.length >> 1) + 1)
    headers.push(lower, string)
  }

  getHeader(name) {
    const lower = lowerCaseName(name)
    const headers = this._headers
    for (let i = 0; i < headers.length; i += 2) {
      if (headers[i] === lower) return headers[i + 1]
    }
    return undefined
  }

  removeHeader(name) {
    if (this._headersSent) {
      throw new Error('Cannot remove headers after they have been sent')
    }
    const lower = lowerCaseName(name)
    const headers = this._headers
    for (let i = 0; i < headers.length; i += 2) {
      if (headers[i] === lower) {
        headers.splice(i, 2)
        return
      }
    }
  }

  // Send headers if not already sent
  _ensureHeadersSent() {
    if (!this._headersSent) {
      this._server._queueHeadersEvent(this._id, this._statusCode, this._headers)
      this._headersSent = true
    }
  }

  // What is queued for a chunk: Buffers as they are, and strings too when
  // the server serializes them itself (straight into the batch, without a
  // Buffer in between); anything else is copied into a Buffer
  _chunk(chunk) {
    if (typeof chunk === 'string') return this._server._queuesStrings === true ? chunk : Buffer.from(chunk)
    return Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)
  }

  write(chunk) {
    if (this._ended) {
      throw new Error('Cannot write after end')
    }

    // Ensure headers are sent first
    this._ensureHeadersSent()

    // Queue DATA event immediately - no local accumulation!
    const data = this._chunk(chunk || '')
    if (data.length > 0) {
      this._server._queueDataEvent(this._id, data)
      // false: more than writableHighWaterMark is on its way out, and
      // 'drain' says when it went
      return this._server._wrote(this, this._id, data.length)
    }

    return true
  }

  end(data) {
    if (this._ended) {
      return
    }
    this._ended = true
    if (this._marked !== 0) this._server._drains.delete(this._id)

    if (!this._headersSent) {
      // Nothing was sent yet: the whole response at once
      this._headersSent = true
      this._server._queueResponse(this._id, this._statusCode, this._headers, data == null ? null : this._chunk(data))
    } else {
      // Queue final DATA event if there's data
      if (data != null) {
        const finalData = this._chunk(data)
        if (finalData.length > 0) {
          this._server._queueDataEvent(this._id, finalData)
        }
      }

      // Queue END event
      this._server._queueEndEvent(this._id)
    }

    // Nothing to call without a listener
    if (this._eventsCount > 0) this.emit('finish')
  }
}

lazyEventEmitter(Response)

// ============================================================================
// Split Buffer Parsers (New Architecture)
// ============================================================================
// These parsers handle the new split buffer architecture where headers and bodies
// are sent on separate streams. Much simpler than BinaryEventParser since each
// parser only handles one event type.

/**
 * Parser for request headers stream (Rust → JS)
 * Buffer format: [request_id: u64, method_len: u8, method, url_len: u16, url, header_count: u16, headers...]...
 * No magic bytes or count - each event is self-delimiting, parse until buffer exhausted
 */
class HeaderParser {
  // `valueEncoding`: how header values are decoded. UTF-8, or 'latin1'
  // like node:http (for its compat layer). Names, methods and urls are
  // ASCII on the wire.
  constructor(valueEncoding = 'utf8') {
    this._leftover = null
    this._values = valueEncoding === 'latin1' ? latin1HeaderValues : headerValues
    if (valueEncoding === 'latin1') latin1Heads ??= new DecodedHeads(HEAD_SLOTS)
    this._heads = valueEncoding === 'latin1' ? latin1Heads : utf8Heads
    // The event a sink is given (see parse)
    this._event = {
      requestId: 0,
      hasBody: false,
      isH2: false,
      isH3: false,
      isHttp10: false,
      session: 0,
      // What is asked of few requests: the flags above bit 3 (see
      // serialize_request_header_into in src/lib.rs), and whether the
      // head has an Expect header
      special: 0,
      expects: false,
      method: '',
      url: '',
      rawHeaders: null,
      sharedHeaders: false,
    }
  }

  /**
   * Parse header events from buffer
   * @param {Buffer} buffer - Binary buffer from readHeaders()
   * @param {object} [sink] - Given every event as it is read
   *   (sink._dispatchHeaderEvent(event)), instead of the array: the event
   *   is one object, filled again for the next head, so a batch that is
   *   dispatched at once allocates none. The sink keeps what it needs of
   *   it, not the event.
   * @param {boolean} [share] - Whether the headers of a head that repeats
   *   may be an array other requests have too (event.sharedHeaders says so):
   *   the caller reads it, and copies it before anyone can change it.
   * @param {number} [length] - How much of `buffer` the events take, for a
   *   buffer that is filled again for every batch: no Buffer is made of
   *   that part then
   * @param {DataView} [whole] - A view of the whole of such a buffer, made
   *   once
   * @returns {Array} Array of {requestId, method, url, rawHeaders}
   */
  parse(buffer, sink = null, share = false, length = buffer.length, whole = null) {
    // Combine leftover data with new buffer
    let data
    let end = length
    let view = whole
    if (this._leftover && this._leftover.length > 0) {
      data = Buffer.concat([this._leftover, length === buffer.length ? buffer : buffer.subarray(0, length)])
      this._leftover = null
      end = data.length
      view = null
    } else {
      data = buffer
    }

    if (end === 0) {
      return []
    }

    view ??= new DataView(data.buffer, data.byteOffset, data.byteLength)
    const values = this._values
    const heads = this._heads
    const events = []
    let offset = 0

    // Parse events until buffer exhausted (each event is self-delimiting)
    while (offset < end) {
      const eventStartOffset = offset

      // Request ID (8 bytes)
      if (offset + 8 > end) {
        this._leftover = copyLeftover(data, eventStartOffset, end)
        return events
      }
      const requestId = readId(view, offset)
      offset += 8

      // Flags (1 byte): bit 0 = request has a body
      if (offset + 1 > end) {
        this._leftover = copyLeftover(data, eventStartOffset, end)
        return events
      }
      const flags = view.getUint8(offset)
      const hasBody = (flags & 1) === 1
      // Bits 1 and 2: HTTP/2, HTTP/1.0, or both for HTTP/3. An HTTP/3
      // request is handled like an HTTP/2 one, under its own name.
      const isH2 = (flags & 2) === 2
      const isH3 = (flags & 6) === 6
      const isHttp10 = (flags & 6) === 4
      offset += 1

      // Bit 3: the HTTP/2 session id follows (node:http2 servers)
      let session = 0
      if ((flags & 8) === 8) {
        if (offset + 8 > end) {
          this._leftover = copyLeftover(data, eventStartOffset, end)
          return events
        }
        session = readId(view, offset)
        offset += 8
      }

      // The head: method, url and headers, each field after its length.
      // All of it is there, or it waits for the next read.
      const headEnd = requestHeadEnd(view, offset, end)
      if (headEnd === -1) {
        this._leftover = copyLeftover(data, eventStartOffset, end)
        return events
      }
      const methodLen = view.getUint8(offset)
      const urlLen = view.getUint16(offset + 1 + methodLen, true)
      const urlEnd = offset + 3 + methodLen + urlLen
      const headerCount = view.getUint16(urlEnd, true)

      let method
      let url
      let rawHeaders
      let sharedHeaders = false
      let expects = false
      const kept = headEnd - offset <= HEAD_MAX_LENGTH ? heads.find(view, offset, headEnd, urlEnd) : -2
      if (kept >= 0) {
        // The head of an earlier request, byte for byte (see DecodedHeads)
        method = heads.methods[kept]
        url = heads.urls[kept]
        expects = heads.expects[kept] === 1
        const known = heads.headers[kept]
        if (share) {
          rawHeaders = known
          sharedHeaders = true
        } else {
          rawHeaders = known.slice()
        }
      } else {
        // An array of the size the headers take. One that grows as they
        // are pushed is allocated two or three times for the headers of a
        // browser, and holds a dozen empty slots for those of one header.
        // oxlint-disable-next-line no-new-array
        rawHeaders = new Array(headerCount * 2)
        method = methods.get(data, view, offset + 1, methodLen)
        url = urls.get(data, view, urlEnd - urlLen, urlLen)
        let at = urlEnd + 2
        for (let j = 0; j < headerCount; j++) {
          // Name length (1 byte), name, value length (2 bytes), value
          const nameLen = view.getUint8(at)
          const headerName = headerNames.get(data, view, at + 1, nameLen)
          rawHeaders[j * 2] = headerName
          // hyper gives the names in lower case
          if (nameLen === 6 && headerName === 'expect') expects = true
          at += 1 + nameLen
          const valueLen = view.getUint16(at, true)
          rawHeaders[j * 2 + 1] = values.get(data, view, at + 2, valueLen)
          at += 2 + valueLen
        }
        if (kept === -1) heads.keep(view, offset, headEnd, method, url, rawHeaders, expects)
      }
      offset = headEnd

      if (sink === null) {
        events.push({
          requestId,
          hasBody,
          isH2,
          isH3,
          isHttp10,
          session,
          special: flags >> 4,
          expects,
          method,
          url,
          rawHeaders,
          sharedHeaders,
        })
        continue
      }
      const event = this._event
      event.requestId = requestId
      event.hasBody = hasBody
      event.isH2 = isH2
      event.isH3 = isH3
      event.isHttp10 = isHttp10
      event.session = session
      event.special = flags >> 4
      event.expects = expects
      event.method = method
      event.url = url
      event.rawHeaders = rawHeaders
      event.sharedHeaders = sharedHeaders
      sink._dispatchHeaderEvent(event)
      // The request's, not the parser's
      event.rawHeaders = null
    }

    return events
  }
}

/**
 * Parser for request bodies stream (Rust → JS)
 * Buffer format: [request_id: u64, len: u32, data]...
 * len == 0 signals end-of-stream for that request_id
 * No magic bytes or count - each event is self-delimiting, parse until buffer exhausted
 */
// Body event lengths that are markers, not data (see src/lib.rs): an aborted
// request, a connection that timed out before sending a request head (the
// id is a raw connection's), a request that did not arrive in full in time
const REQUEST_ABORTED = 0xffffffff
// Set in the `special` of a request whose head is over maxHeaderSize
// (SPECIAL_OVERFLOW in src/lib.rs)
const SPECIAL_OVERFLOW = 4
const CONNECTION_TIMED_OUT = 0xfffffffe
const REQUEST_TIMED_OUT = 0xfffffffd
// HTTP/2 sessions of node:http2 servers opened and ended (the id is the
// session's)
const SESSION_OPENED = 0xfffffffc
const SESSION_CLOSED = 0xfffffffb
// A chunk that is not in the batch but in a Buffer of its own, handed over
// with it or, on the thread transport, with a batch before it
// (REQUEST_CHUNK_APART in src/lib.rs)
const REQUEST_CHUNK_APART = 0xfffffffa
// A chunk of a request body of this size or more comes apart, on both
// transports (REQUEST_APART_MIN in src/lib.rs)
const REQUEST_APART_MIN = 8 * 1024
// A raw connection (the socket of an 'upgrade' or 'connect', the id is the
// connection's): everything written to it is sent, as it asked to hear;
// the connection is gone
const RAW_DRAINED = 0xfffffff9
const RAW_CLOSED = 0xfffffff8
// What a response wrote before it asked (RESPONSE_WANT_DRAIN) was taken to
// be sent
const RESPONSE_DRAINED = 0xffffffe7
// What a client sent is no request, or its connection ended inside a
// request head: CLIENT_ERROR_MIN plus one of the CLIENT_ERROR_CODES. The
// id is that of the raw connection to answer on.
const CLIENT_ERROR_MIN = 0xffffffe8
const CLIENT_ERROR_MAX = 0xfffffff7
// As node:http's parser would say it: [code, reason]
const CLIENT_ERROR_CODES = [
  ['HPE_INTERNAL', 'Internal error'],
  ['HPE_INVALID_METHOD', 'Invalid method encountered'],
  ['HPE_INVALID_CONTENT_LENGTH', 'Invalid character in Content-Length'],
  ['HPE_HEADER_OVERFLOW', 'Header overflow'],
  ['HPE_INVALID_EOF_STATE', 'Invalid EOF state'],
  ['HPE_INVALID_VERSION', 'Invalid HTTP version'],
  ['HPE_INVALID_URL', 'Invalid characters in url'],
  ['HPE_INVALID_HEADER_TOKEN', 'Invalid header token'],
  ['HPE_INVALID_TRANSFER_ENCODING', 'Invalid Transfer-Encoding header value'],
]
// Lengths from here up are markers
const BODY_MARKER_MIN = 0xffffffe0

// node:http's responses to a client error without 'clientError' listener
const BAD_REQUEST_RESPONSE = Buffer.from('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n', 'latin1')
const HEADER_OVERFLOW_RESPONSE = Buffer.from(
  'HTTP/1.1 431 Request Header Fields Too Large\r\nConnection: close\r\n\r\n',
  'latin1',
)
// node:http's response to a request timeout without 'clientError' listener
const REQUEST_TIMEOUT_RESPONSE = Buffer.from('HTTP/1.1 408 Request Timeout\r\nConnection: close\r\n\r\n', 'latin1')

// A partial event at the end of a read is copied: the read loops hand the
// same buffer to native code for a later read before the event completes
function copyLeftover(data, offset, end = data.length) {
  return Buffer.from(data.subarray(offset, end))
}

// Makes the chunks of parsed body events safe to keep while `readBuffer`,
// which they may be views of, is read into again. A little data is copied
// out; more than that keeps the buffer, and the caller reads into another
// one: returns whether it has to.
const COPIED_CHUNKS_MAX_BYTES = 16 * 1024

// Gives the events of chunks that came apart from their batch
// (REQUEST_CHUNK_APART) their chunk: the next of `apart`, which has them in
// the order of their events
function takeApart(events, apart) {
  let next = 0
  for (let i = 0; i < events.length; i++) {
    const event = events[i]
    if (event.len !== REQUEST_CHUNK_APART) continue
    event.data = apart[next++]
    event.len = event.data.length
  }
  if (next === apart.length) apart.length = 0
  else if (next > 0) apart.splice(0, next)
}

function keepChunks(events, readBuffer) {
  const memory = readBuffer.buffer
  let bytes = 0
  for (let i = 0; i < events.length; i++) {
    const data = events[i].data
    // Chunks that follow a parser's leftover are in a buffer of their own
    if (data !== null && data.buffer === memory) bytes += data.length
  }
  if (bytes === 0) return false
  if (bytes > COPIED_CHUNKS_MAX_BYTES) return true
  for (let i = 0; i < events.length; i++) {
    const event = events[i]
    if (event.data !== null && event.data.buffer === memory) event.data = Buffer.from(event.data)
  }
  return false
}

class BodyParser {
  constructor() {
    this._leftover = null
  }

  /**
   * Parse body events from buffer
   * @param {Buffer} buffer - Binary buffer from readBodies()
   * @returns {Array} Array of {requestId, len, data} where len=0 means end-of-stream
   */
  parse(buffer) {
    let data
    if (this._leftover && this._leftover.length > 0) {
      data = Buffer.concat([this._leftover, buffer])
      this._leftover = null
    } else {
      data = buffer
    }

    if (data.length === 0) {
      return []
    }

    const view = new DataView(data.buffer, data.byteOffset, data.byteLength)
    const events = []
    let offset = 0

    // Parse events until buffer exhausted (each event is self-delimiting)
    while (offset < data.length) {
      const eventStartOffset = offset

      // Request ID (8 bytes) + len (4 bytes)
      if (offset + 12 > data.length) {
        this._leftover = copyLeftover(data, eventStartOffset)
        return events
      }

      const requestId = readId(view, offset)
      offset += 8

      const len = view.getUint32(offset, true)
      offset += 4

      if (len === 0) {
        // End-of-stream signal
        events.push({ requestId, len: 0, data: null })
      } else if (len >= BODY_MARKER_MIN) {
        // A marker (abort, timeout, a chunk that comes apart): no data
        events.push({ requestId, len, data: null })
      } else {
        // Body data
        if (offset + len > data.length) {
          this._leftover = copyLeftover(data, eventStartOffset)
          return events
        }
        const bodyData = data.subarray(offset, offset + len)
        offset += len
        events.push({ requestId, len, data: bodyData })
      }
    }

    return events
  }
}

// ============================================================================
// Split Buffer Response Serializers (New Architecture)
// ============================================================================
// Serializers for the new split buffer architecture where response headers
// and bodies are sent on separate streams (JS → Rust).

// What a response head, or the trailers of a response, can carry. A name
// is counted in 16 bits (and hyper takes none longer), a value in 32, more
// than a string holds, and a head has as many headers as hyper's map takes
// with room for the ones it adds itself. What is over is refused where the
// application sets it (setHeader(), writeHead(), addTrailers()), like a
// name that is no token: a length is never cut to the width of its field,
// which would have the bytes after it read as more headers and more
// responses (see for_each_response in src/lib.rs, which checks a batch
// whole all the same).
const MAX_HEADER_NAME_LENGTH = 0xffff
const MAX_RESPONSE_HEADERS = 16384

function outOfRange(message) {
  const error = new RangeError(message)
  error.code = 'ERR_OUT_OF_RANGE'
  return error
}

function nameTooLong(length) {
  return outOfRange(`A header name can be ${MAX_HEADER_NAME_LENGTH} bytes long at most. Received one of ${length}`)
}

function tooManyHeaders(count) {
  return outOfRange(`A response can have ${MAX_RESPONSE_HEADERS} headers at most. Received ${count}`)
}

// Throws for a flat [name, value, ...] list no response head can carry.
// Names are tokens, a byte per char.
function checkHeaderList(headers) {
  const length = headers.length
  if (length > MAX_RESPONSE_HEADERS * 2) throw tooManyHeaders(length >> 1)
  for (let i = 0; i < length; i += 2) {
    if (headers[i].length > MAX_HEADER_NAME_LENGTH) throw nameTooLong(headers[i].length)
  }
}

// The most bytes writeHeaderList() takes for a flat [name, value, ...]
// list: a char is at most 3 bytes of UTF-8 (a surrogate pair, two chars,
// is 4), and one of latin1 (with the 3 bytes writeLatin1() may write past
// the last string)
function headerListSize(headers, utf8) {
  let chars = 0
  for (let i = 0; i < headers.length; i++) chars += headers[i].length
  return 2 + (headers.length >> 1) * 6 + (utf8 ? chars * 3 : chars + 3)
}

// Writes the headers of a response head, a flat [name, value, ...] list:
// their count (16 bits), then each name after its length (16 bits) and
// each value after its own (32 bits). Of a Response (`utf8`): strings, as
// UTF-8. Of node:http compat: latin1, straight into the buffer, like
// node:http writes heads. Returns the offset after them.
//
// Throws for a list that does not fit these fields (see
// MAX_HEADER_NAME_LENGTH), which the callers refused before: what it wrote
// by then is past the offset it was given, and the caller's to forget.
//
// The length of a value is written a byte at a time: V8 calls its builtin
// for a 32-bit DataView write here (setUint32 and setInt32 alike), 80
// instructions per header, where it writes four bytes in place.
function writeHeaderList(buffer, view, offset, headers, utf8) {
  const length = headers.length
  if (length > MAX_RESPONSE_HEADERS * 2) throw tooManyHeaders(length >> 1)
  view.setUint16(offset, length >> 1, true)
  offset += 2
  if (utf8) {
    for (let j = 0; j < length; j += 2) {
      const nameLength = writeString(buffer, view, headers[j], offset + 2)
      if (nameLength > MAX_HEADER_NAME_LENGTH) throw nameTooLong(nameLength)
      view.setUint16(offset, nameLength, true)
      offset += 2 + nameLength
      const valueLength = writeString(buffer, view, headers[j + 1], offset + 4)
      buffer[offset] = valueLength
      buffer[offset + 1] = valueLength >>> 8
      buffer[offset + 2] = valueLength >>> 16
      buffer[offset + 3] = valueLength >>> 24
      offset += 4 + valueLength
    }
    return offset
  }
  for (let j = 0; j < length; j += 2) {
    const name = headers[j]
    const value = headers[j + 1]
    if (name.length > MAX_HEADER_NAME_LENGTH) throw nameTooLong(name.length)
    view.setUint16(offset, name.length, true)
    offset += 2 + writeLatin1(buffer, view, name, offset + 2)
    const valueLength = value.length
    buffer[offset] = valueLength
    buffer[offset + 1] = valueLength >>> 8
    buffer[offset + 2] = valueLength >>> 16
    buffer[offset + 3] = valueLength >>> 24
    offset += 4 + writeLatin1(buffer, view, value, offset + 4)
  }
  return offset
}

/**
 * Serialize response headers for the headers stream (JS → Rust)
 * Buffer format: [request_id: u64, status: u16, header_count: u16, headers...]...
 * with each header as [name_len: u16, name, value_len: u32, value]
 * No magic bytes or count - each event is self-delimiting, parse until buffer exhausted
 * Throws for a head that does not fit this format (see MAX_HEADER_NAME_LENGTH)
 * @param {Array} events - Array of {requestId, statusCode, headers}
 * @param {Buffer} [targetBuffer] - Optional pre-allocated buffer to write into
 * @returns {Buffer} Buffer containing serialized data (subarray of targetBuffer if provided)
 */
function serializeResponseHeaders(events, targetBuffer) {
  if (events.length === 0) {
    return Buffer.alloc(0)
  }

  // The most the events can take: a char is at most 3 bytes of UTF-8
  // (a surrogate pair, two chars, is 4)
  let bufferSize = 0 // no magic or count needed
  // The header names of each event (undefined for a flat list)
  const names = []

  for (let i = 0; i < events.length; i++) {
    bufferSize += 8 + 2 + 2 // request_id + status + header_count
    const headers = events[i].headers
    if (Array.isArray(headers)) {
      // Flat [name, value, ...] list (see writeHeaderList); the count is
      // in the 12 bytes above
      bufferSize += headerListSize(headers, events[i].utf8 === true) - 2
      names.push(undefined)
      continue
    }
    const keys = Object.keys(headers)
    if (keys.length > MAX_RESPONSE_HEADERS) throw tooManyHeaders(keys.length)
    for (let j = 0; j < keys.length; j++) {
      const name = keys[j]
      const value = headers[name]
      // What is not a string is written as one
      bufferSize += 6 + (name.length + (typeof value === 'string' ? value : String(value)).length) * 3
    }
    names.push(keys)
  }

  // Use target buffer if provided and large enough, otherwise allocate
  const buffer = targetBuffer && targetBuffer.length >= bufferSize ? targetBuffer : Buffer.allocUnsafe(bufferSize)
  const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength)
  let offset = 0

  // No magic or count - events are self-delimiting

  for (let i = 0; i < events.length; i++) {
    const event = events[i]

    // Request ID (8 bytes)
    writeId(view, offset, event.requestId)
    offset += 8

    // Status code (2 bytes)
    view.setUint16(offset, event.statusCode, true)
    offset += 2

    // Headers
    const headers = event.headers
    const keys = names[i]
    if (keys === undefined) {
      offset = writeHeaderList(buffer, view, offset, headers, event.utf8 === true)
      continue
    }
    view.setUint16(offset, keys.length, true)
    offset += 2

    // Names and values as UTF-8, each after its length
    for (let j = 0; j < keys.length; j++) {
      const name = keys[j]
      const nameLength = writeString(buffer, view, name, offset + 2)
      if (nameLength > MAX_HEADER_NAME_LENGTH) throw nameTooLong(nameLength)
      view.setUint16(offset, nameLength, true)
      offset += 2 + nameLength

      const value = headers[name]
      const valueLength = writeString(buffer, view, typeof value === 'string' ? value : String(value), offset + 4)
      // A byte at a time, as in writeHeaderList
      buffer[offset] = valueLength
      buffer[offset + 1] = valueLength >>> 8
      buffer[offset + 2] = valueLength >>> 16
      buffer[offset + 3] = valueLength >>> 24
      offset += 4 + valueLength
    }
  }

  // Return only the portion that was written (subarray for reused buffers)
  return buffer.subarray(0, offset)
}

/**
 * Serialize response bodies for the bodies stream (JS → Rust)
 * Buffer format: [request_id: u64, len: u32, data]...
 * len == 0 signals end-of-stream for that request_id
 * No magic bytes or count - each event is self-delimiting, parse until buffer exhausted
 * @param {Array} events - Array of {requestId, len, data} where len=0 means end
 * @param {Buffer} [targetBuffer] - Optional pre-allocated buffer to write into
 * @returns {Buffer} Buffer containing serialized data (subarray of targetBuffer if provided)
 */
// Response-body length announcing trailers (see src/lib.rs): their header
// block's length and the block follow
const RESPONSE_TRAILERS = 0xfffffffe
// Response-body length that resets the connection mid-body
const RESPONSE_RESET = 0xffffffff

// A header block of flat [name, value, ...] pairs, like a response head's
// (see writeHeaderList): count, then latin1 name and value with their
// lengths. Throws for what does not fit, like writeHeaderList().
function serializeHeaderBlock(pairs) {
  checkHeaderList(pairs)
  // latin1: a byte per char
  let size = 2
  for (let i = 0; i < pairs.length; i += 2) size += 6 + pairs[i].length + pairs[i + 1].length
  const block = Buffer.allocUnsafe(size)
  block.writeUInt16LE(pairs.length >> 1, 0)
  let offset = 2
  for (let i = 0; i < pairs.length; i += 2) {
    const name = pairs[i]
    const value = pairs[i + 1]
    block.writeUInt16LE(name.length, offset)
    offset += 2
    offset += block.latin1Write(name, offset)
    block.writeUInt32LE(value.length, offset)
    offset += 4
    offset += block.latin1Write(value, offset)
  }
  return block
}

// A Buffer of a response body of this size or more is not written into the
// batch of body events: Rust gets the Buffer itself, next to the batch, and
// sends its bytes from where they are. The batch has an event marked
// RESPONSE_CHUNK_APART in its place (see parse_response_bodies_apart in
// src/lib.rs). Like a chunk given to node:http, it must not be written to
// until it is sent. Smaller ones cost less copied, many to a batch, than
// referenced one by one: measured with res.end(buffer), the two cost the
// same at 16 KiB on the local transport. On the thread transport, where a
// copied chunk is copied once more on its way to the other thread, by
// reference takes a tenth less CPU at 8 KiB and at 12 KiB, and the same
// at 4 KiB.
const APART_MIN = 16 * 1024
const APART_MIN_THREAD = 8 * 1024
// What a batch of body events of the thread transport holds before it goes
// to Rust without waiting for more (see Server._flushedFull)
const BATCH_FULL = 64 * 1024
const RESPONSE_CHUNK_APART = 0xfffffffd
// A body event that asks to be told (RESPONSE_DRAINED) when the chunks
// before it were taken to be sent: write() returned false
const RESPONSE_WANT_DRAIN = 0xfffffffc
// What a response may have on its way out before write() returns false,
// like the writableHighWaterMark of a socket of node:http
const RESPONSE_HIGH_WATER_MARK = 16 * 1024
// How much of a response the transport takes as it comes, before any of
// it counts as waiting (writableLength): see Server._wrote. What a
// socket's send buffer is to node:http.
const RESPONSE_WINDOW = 1024 * 1024
const RESPONSE_WINDOW_HALF = RESPONSE_WINDOW / 2
// Rust reads the length of a chunk in 32 bits, the largest of which are
// markers: a Buffer of this size or more goes in parts (see splitHuge)
const APART_MAX = 0xfffffff0
// The largest of these parts
const PART_MAX = 0x40000000

// Whether a chunk of a response body goes to Rust as it is, next to the
// batch. One of APART_MAX or more does too, in parts: whoever queues it
// asks splitHuge() for them.
function goesApart(data, min = APART_MIN) {
  return typeof data !== 'string' && data !== null && data.length >= min
}

// A Buffer whose length the 32 bits of a body event cannot say, as views of
// its memory that are about as long as each other, PART_MAX at most
function splitHuge(data) {
  const count = Math.ceil(data.length / PART_MAX)
  const size = Math.ceil(data.length / count)
  const parts = []
  for (let start = 0; start < data.length; start += size) {
    parts.push(data.subarray(start, Math.min(start + size, data.length)))
  }
  return parts
}

// `apart`: where the large Buffers go instead of the batch (see APART_MIN),
// in the order of their events. Without it everything is in the batch.
function serializeResponseBodies(events, targetBuffer, apart = null) {
  if (events.length === 0) {
    return Buffer.alloc(0)
  }

  // Calculate buffer size: for a string chunk, the most it can take (a
  // char is at most 3 bytes of UTF-8)
  let bufferSize = 0 // no magic or count needed
  for (let i = 0; i < events.length; i++) {
    bufferSize += 8 + 4 // request_id + len
    // Markers (end, reset) carry no data; trailers carry their length
    const data = events[i].data
    if (data) {
      if (apart !== null && events[i].len !== RESPONSE_TRAILERS && goesApart(data, APART_MIN_THREAD)) continue
      bufferSize += typeof data === 'string' ? data.length * 3 : data.length
      if (events[i].len === RESPONSE_TRAILERS) bufferSize += 4
    }
  }

  // Use target buffer if provided and large enough, otherwise allocate
  const buffer = targetBuffer && targetBuffer.length >= bufferSize ? targetBuffer : Buffer.allocUnsafe(bufferSize)
  const view = new DataView(buffer.buffer, buffer.byteOffset, buffer.byteLength)
  let offset = 0

  // No magic or count - events are self-delimiting

  for (let i = 0; i < events.length; i++) {
    const event = events[i]

    // Request ID (8 bytes)
    writeId(view, offset, event.requestId)
    offset += 8

    // A string chunk (never empty): its length in bytes is known once it
    // is written
    if (typeof event.data === 'string') {
      const length = writeString(buffer, view, event.data, offset + 4)
      view.setUint32(offset, length, true)
      offset += 4 + length
      continue
    }

    // The length of a chunk is said in 32 bits, the largest of which are
    // markers, in the batch and apart from it: larger Buffers were split
    // before they were queued (see splitHuge)
    if (event.data && event.data.length >= APART_MAX) {
      throw outOfRange(`A body chunk is shorter than ${APART_MAX} bytes. Received ${event.data.length}`)
    }

    if (apart !== null && event.data && event.len !== RESPONSE_TRAILERS && goesApart(event.data, APART_MIN_THREAD)) {
      view.setUint32(offset, RESPONSE_CHUNK_APART, true)
      offset += 4
      apart.push(event.data)
      continue
    }

    // Length (4 bytes) - 0 means end of stream
    view.setUint32(offset, event.len, true)
    offset += 4

    if (event.len === RESPONSE_TRAILERS) {
      view.setUint32(offset, event.data.length, true)
      offset += 4
    }

    // Data (if len > 0)
    if (event.len > 0 && event.data) {
      buffer.set(event.data, offset)
      offset += event.data.length
    }
  }

  // Return only the portion that was written (subarray for reused buffers)
  return buffer.subarray(0, offset)
}

/**
 * Server class - wraps native HttpServer with EventEmitter pattern
 * Compatible with Node.js http.Server API
 */
// What listen() was given: a port, a host and a callback, each optional, the
// callback last. The port may be a string of digits, as it is when it comes
// from the environment. Anything else is refused here, by name: the addon
// would refuse it too, with the conversion that failed (or take 1.5 for
// port 1).
function listenArguments(args) {
  let callback
  if (typeof args[args.length - 1] === 'function') {
    callback = args[args.length - 1]
    args = args.slice(0, -1)
  }
  let port = args[0] ?? 0
  const host = args[1] ?? '127.0.0.1'
  if (typeof port === 'string' && /^[0-9]+$/.test(port.trim())) port = Number(port)
  if (typeof port !== 'number' || !Number.isInteger(port) || port < 0 || port > 65535) {
    const err = new RangeError(`Port should be >= 0 and < 65536. Received ${received(args[0])}.`)
    err.code = 'ERR_SOCKET_BAD_PORT'
    throw err
  }
  if (typeof host !== 'string') {
    const err = new TypeError(`The "host" argument must be of type string. Received ${received(host)}.`)
    err.code = 'ERR_INVALID_ARG_TYPE'
    throw err
  }
  return { port, host, callback }
}

function received(value) {
  return `type ${typeof value} (${inspect(value, { depth: 0 })})`
}

class Server extends EventEmitter {
  constructor(handler, options = {}) {
    super()

    if (typeof handler !== 'function') {
      throw new TypeError('handler must be a function')
    }

    this._handler = handler
    // The async scope of its requests, made in listen() (see async-scope.js)
    this._scope = null
    this._scopeType = 'napi-http.request'

    if (options.http3 === true && (options.key == null || options.cert == null)) {
      throw new Error('http3 needs key and cert')
    }
    // The port is shared with the other servers that ask for it too
    // (SO_REUSEPORT), in this thread, another or another process: listen()
    // says when the system cannot, or the server speaks HTTP/3
    this._reusePort = options.reusePort === true

    // Build native options with defaults - all fields are required by Rust
    // Uses the new 13-param format: 4 streams × 3 params + bodyBufferSize
    const nativeOptions = {
      // Request Headers (Rust → JS): fast flush for low TTFB
      requestHeadersBufferSize: options.requestHeadersBufferSize ?? DEFAULT_OPTIONS.requestHeadersBufferSize,
      requestHeadersBatchMinBytes: options.requestHeadersBatchMinBytes ?? DEFAULT_OPTIONS.requestHeadersBatchMinBytes,
      requestHeadersBatchMaxWaitUs:
        options.requestHeadersBatchMaxWaitUs ?? DEFAULT_OPTIONS.requestHeadersBatchMaxWaitUs,

      // Request Bodies (Rust → JS): throughput optimized
      requestBodiesBufferSize: options.requestBodiesBufferSize ?? DEFAULT_OPTIONS.requestBodiesBufferSize,
      requestBodiesBatchMinBytes: options.requestBodiesBatchMinBytes ?? DEFAULT_OPTIONS.requestBodiesBatchMinBytes,
      requestBodiesBatchMaxWaitUs: options.requestBodiesBatchMaxWaitUs ?? DEFAULT_OPTIONS.requestBodiesBatchMaxWaitUs,

      // Response Headers (JS → Rust): fast response initiation
      responseHeadersBufferSize: options.responseHeadersBufferSize ?? DEFAULT_OPTIONS.responseHeadersBufferSize,
      responseHeadersBatchMinBytes:
        options.responseHeadersBatchMinBytes ?? DEFAULT_OPTIONS.responseHeadersBatchMinBytes,
      responseHeadersBatchMaxWaitUs:
        options.responseHeadersBatchMaxWaitUs ?? DEFAULT_OPTIONS.responseHeadersBatchMaxWaitUs,

      // Response Bodies (JS → Rust): throughput optimized
      responseBodiesBufferSize: options.responseBodiesBufferSize ?? DEFAULT_OPTIONS.responseBodiesBufferSize,
      responseBodiesBatchMinBytes: options.responseBodiesBatchMinBytes ?? DEFAULT_OPTIONS.responseBodiesBatchMinBytes,
      responseBodiesBatchMaxWaitUs:
        options.responseBodiesBatchMaxWaitUs ?? DEFAULT_OPTIONS.responseBodiesBatchMaxWaitUs,

      // Per-request body buffer size
      bodyBufferSize: options.bodyBufferSize ?? DEFAULT_OPTIONS.bodyBufferSize,

      // Independent request stream pairs (connections round-robin across them)
      shards: options.shards ?? DEFAULT_OPTIONS.shards,

      // TLS: node:https-style key/cert (PEM strings or Buffers). When both
      // are set the server speaks HTTPS.
      tlsKey: options.key != null ? String(options.key) : undefined,
      tlsCert: options.cert != null ? String(options.cert) : undefined,

      // Timeouts and limits
      requestTimeoutMs: options.requestTimeoutMs ?? DEFAULT_OPTIONS.requestTimeoutMs,
      headersTimeoutMs: options.headersTimeoutMs ?? DEFAULT_OPTIONS.headersTimeoutMs,
      maxHeaderSize: options.maxHeaderSize ?? DEFAULT_OPTIONS.maxHeaderSize,
      maxBodyBytes: options.maxBodyBytes ?? DEFAULT_OPTIONS.maxBodyBytes,

      // node:http2 servers: HTTP/2 connections are sessions JS controls
      http2Sessions: options.http2 === true,
      // `http2: false`: HTTP/1.1 only, like the servers of node:http
      http1Only: options.http2 === false,

      // HTTP/3 too, on the UDP port of the same number (needs key and cert)
      http3: options.http3 === true,
    }
    this._native = new native.HttpServer(nativeOptions)
    this._requestTimeoutMs = nativeOptions.requestTimeoutMs
    this._sweeper = null
    this._running = false
    this._address = null // Cached address for synchronous access

    // The requests something may still come for (their body, their abort,
    // their timeout), each with its Response (IdMap: see id-map.js for why
    // not a Map)
    this._requests = new IdMap() // request_id → Request
    // The request whose handler is running, if it has no body: see
    // _handleRequestStart
    this._answering = 0
    // Set by a handler that returned with its response still open (the
    // local transport asks after each batch: see _onBatch there)
    this._leftOpen = false

    // Pending bodies waiting for headers (bodies may arrive before headers on split streams)
    this._pendingBodies = new IdMap() // request_id → [chunks]
    // The large Buffers of the body events being serialized (see
    // APART_MIN): filled by serializeResponseBodies, emptied once Rust has
    // them
    this._apart = []
    // The responses with a mark out, by request id: the transport is to
    // say when it took what they wrote (see _wrote)
    this._drains = new Map()
    // Raw connections that JS reads ('upgrade', 'connect'), by id: each has
    // _onData(chunk), _onEnd(), _onDrained() and _onClosed(). null until
    // there is one.
    this._raws = null

    // Response queues (separate for headers and bodies)
    this._responseHeadersQueue = []
    this._responseBodiesQueue = []
    // serializeResponseBodies writes string chunks (see Response._chunk)
    this._queuesStrings = true

    // Request batching configuration (JS-side) - for trigger tracking
    this._requestHeadersBatchMinBytes = nativeOptions.requestHeadersBatchMinBytes
    this._requestBodiesBatchMinBytes = nativeOptions.requestBodiesBatchMinBytes

    // Response batching configuration (JS-side) - per-stream thresholds
    this._responseHeadersBatchMinBytes = nativeOptions.responseHeadersBatchMinBytes
    this._responseHeadersBatchMaxWaitUs = nativeOptions.responseHeadersBatchMaxWaitUs
    this._responseBodiesBatchMinBytes = nativeOptions.responseBodiesBatchMinBytes
    this._responseBodiesBatchMaxWaitUs = nativeOptions.responseBodiesBatchMaxWaitUs

    // Track pending response batch size and last flush time for microsecond timing
    this._pendingHeadersBytes = 0
    this._pendingBodiesBytes = 0
    this._pendingBodiesRoom = 0
    this._lastHeadersFlushTime = performance.now()
    this._lastBodiesFlushTime = performance.now()

    // The flushes of the responses answered outside a dispatch (see
    // _scheduleHeadersFlush): at the end of the turn, and after what runs
    // now. A closed server sends nothing more.
    this._flushLaterScheduled = false
    this._flushSoonScheduled = false
    this._flushAtTurnEnd = () => {
      this._flushLaterScheduled = false
      if (this._running) this._flushResponsesNow('time')
    }
    this._flushSoon = () => {
      this._flushSoonScheduled = false
      if (this._running) this._flushResponsesNow('size')
    }

    // Pending read of each shard, resolved by _onHeadersRead/_onBodiesRead
    this._headersWaiters = []
    this._bodiesWaiters = []
    // The chunks that came apart from the body events of each shard, until
    // their events are parsed (see _onBodiesRead)
    this._chunksApart = []
    this._referenced = true

    // True while the headers read loop dispatches a batch - responses queued
    // during dispatch ride the next exchange call instead of eager flushes
    this._dispatching = false

    // Stateful event parsers for handling partial reads
    // One parser pair per shard - each shard is an independent stream pair
    // with its own partial-read state
    this._shards = nativeOptions.shards
    this._headerParsers = []
    // Request copies the headers of a head that repeats when it is asked
    // for them (see HeaderParser.parse); the compat requests keep the array
    this._shareHeads = true
    this._bodyParsers = []
    for (let i = 0; i < this._shards; i++) {
      this._headerParsers.push(new HeaderParser())
      this._bodyParsers.push(new BodyParser())
      this._chunksApart.push([])
    }

    // Read buffer sizes - each shard read loop allocates its own double buffers
    this._requestHeadersBufferSize = nativeOptions.requestHeadersBufferSize
    this._requestBodiesBufferSize = nativeOptions.requestBodiesBufferSize

    // Pre-allocated buffers for response writing - reused every flush
    this._responseHeadersBuffer = Buffer.allocUnsafe(nativeOptions.responseHeadersBufferSize)
    this._responseBodiesBuffer = Buffer.allocUnsafe(nativeOptions.responseBodiesBufferSize)

    // Stats collection is opt-in for performance (hrtime.bigint() has overhead)
    this._collectStats = options.collectStats ?? DEFAULT_OPTIONS.collectStats

    // Batch statistics for performance analysis (only created if collectStats is true)
    this._stats = this._collectStats
      ? new BatchStats({
          responseBatchMinBytes: this._responseBodiesBatchMinBytes,
          responseBatchMaxWaitUs: this._responseBodiesBatchMaxWaitUs,
          eventBatchMinBytes: nativeOptions.requestBodiesBatchMinBytes,
          eventBatchMaxWaitUs: nativeOptions.requestBodiesBatchMaxWaitUs,
        })
      : null
  }

  /**
   * Start listening on port/host
   * @param {number|string} [port=0] 0: the system picks one (see address())
   * @param {string} [host='127.0.0.1']
   * @param {function} [callback] a listener of 'listening', for this once
   * @returns {Promise<Server>}
   */
  async listen(...args) {
    const { port, host, callback } = listenArguments(args)
    this._bind(port, host)
    if (callback !== undefined) this.once('listening', callback)
    this.emit('listening')
    return this
  }

  // Binds (synchronously, like net.Server) and starts serving
  _bind(port, host, path) {
    // What listen() was called in is what handlers start in
    this._scope = new RequestScope(this._scopeType)
    // http.Server settings, set by the node:http compat layer. With a path,
    // a unix socket
    this._native.listen(port, host, {
      keepAliveTimeout: this.keepAliveTimeout,
      maxRequestsPerSocket: this.maxRequestsPerSocket,
      headersTimeout: this.headersTimeout,
      requestTimeout: this.requestTimeout,
      connectionsCheckingInterval: this.connectionsCheckingInterval,
      path,
      reusePort: this._reusePort,
    })

    // Cache the address for synchronous access (net.Server reports a unix
    // socket by its path)
    this._address = path ?? this._native.address()

    // Start the event loops
    this._running = true
    this._startEventLoop()

    // Sweeper: when Rust times a request out (503), the handler never calls
    // res.end(), so the Request/Response pair would leak from these maps.
    // Reclaim anything well past the timeout and emit 'close' on both.
    if (this._requestTimeoutMs > 0) {
      const period = Math.min(Math.max(this._requestTimeoutMs, 100), 1000)
      const deadline = this._requestTimeoutMs * 2 + 100
      this._sweeper = setInterval(() => {
        const now = Date.now()
        for (const [id, req] of this._requests) {
          if (req._created !== undefined && now - req._created > deadline) {
            const res = req._response
            this._requests.delete(id)
            if (res && !res._ended) {
              res._ended = true
              res.emit('close')
            }
            req.emit('close')
          }
        }
      }, period)
      this._sweeper.unref()
    }
  }

  // Which transport the server runs on (see transport.js)
  get transport() {
    return 'thread'
  }

  /**
   * Get server address info (synchronous - like Node.js http.Server)
   * @returns {{port: number, address: string, family: string}|null}
   */
  address() {
    return this._address
  }

  /**
   * Close the server
   * @returns {Promise<void>}
   */
  async close() {
    await this._shutdown()
    this.emit('close')
  }

  // Stops serving; resolves once the native server is closed. The native
  // close waits for in-flight requests, which keep being served meanwhile
  async _shutdown() {
    // Before anything is awaited: the port is free when close() returns,
    // like after net.Server.close()
    this._native.stopAccepting()
    if (this._sweeper) {
      clearInterval(this._sweeper)
      this._sweeper = null
    }
    const busy = this._busyRequests()
    if (busy === undefined) {
      await this._native.close()
    } else {
      // Like http.Server.close(): the connections without a response
      // under way are told to close before this returns, so that what
      // this side knows now is what decides (see close_idle)
      this._native.closeIdle(busy)
      await this._native.close()
    }
    this._running = false
    this._closeRaws()
  }

  // The server is closed: what is left of its raw connections (those whose
  // client ended its side) is closed too
  _closeRaws() {
    const raws = this._raws
    if (raws === null || raws.size === 0) return
    this._raws = null
    for (const raw of raws.values()) raw._onClosed()
  }

  // http.Server.closeAllConnections(): requests in flight are dropped too.
  // `closing`: close() was called before (see close_all_connections)
  _closeAllConnections(closing) {
    this._native?.closeAllConnections(closing)
  }

  // Client address of a request, while its connection serves it
  _peerAddress(id) {
    return this._native.peerAddress(id)
  }

  // Requests whose response is not finished, for close() to keep their
  // connections open (undefined: every request in flight)
  _busyRequests() {
    return undefined
  }

  /**
   * Get batch statistics as a plain object for logging/analysis.
   * Returns null if stats collection is disabled.
   * @returns {Object|null} Statistics including histograms and flush triggers, or null
   */
  getStats() {
    return this._stats ? this._stats.getStats() : null
  }

  /**
   * Get a human-readable summary of batch statistics.
   * Returns a message if stats collection is disabled.
   * @returns {string} Multi-line summary string
   */
  getStatsSummary() {
    return this._stats ? this._stats.getSummary() : 'Stats collection is disabled. Enable with { collectStats: true }'
  }

  /**
   * Reset batch statistics. No-op if stats collection is disabled.
   */
  resetStats() {
    if (this._stats) {
      this._stats.reset()
    }
  }

  // =========================================================================
  // Internal: Response Event Queue
  // =========================================================================

  // A response head: `headers` is its flat [name, value...] list. Of a
  // Response, strings sent as UTF-8; of node:http compat (`utf8` false),
  // as latin1.
  //
  // Throws for a list no head can carry (see MAX_HEADER_NAME_LENGTH), here
  // where its response is written: the batch is serialized later, when
  // nobody could hear of it.
  _queueHeadersEvent(requestId, statusCode, headers, utf8 = true) {
    const length = headers.length
    if (length > MAX_RESPONSE_HEADERS * 2) throw tooManyHeaders(length >> 1)
    // Estimate header size: requestId(8) + statusCode(2) + headerCount(2),
    // then nameLen(2) + valueLen(4) per header and the header data
    let headerBytes = 12 + (length >> 1) * 6
    for (let i = 0; i < length; i += 2) {
      const nameLength = headers[i].length
      if (nameLength > MAX_HEADER_NAME_LENGTH) throw nameTooLong(nameLength)
      headerBytes += nameLength + headers[i + 1].length
    }
    this._responseHeadersQueue.push({
      requestId,
      statusCode,
      headers,
      utf8,
    })
    this._pendingHeadersBytes += headerBytes

    // Schedule flush if not already scheduled (demand-driven)
    this._scheduleHeadersFlush()
  }

  // A whole response: the head, and the body if there is one (`data`: a
  // string or a Buffer, or null). What res.end() sends when nothing of the
  // response went out before.
  _queueResponse(requestId, statusCode, headers, data) {
    this._queueHeadersEvent(requestId, statusCode, headers)
    if (data !== null && data.length > 0) this._queueDataEvent(requestId, data)
    this._queueEndEvent(requestId)
  }

  // Resets a response whose head was sent (RESPONSE_RESET in src/lib.rs)
  _queueResetEvent(requestId) {
    this._responseBodiesQueue.push({ requestId, len: RESPONSE_RESET, data: null })
    this._pendingBodiesBytes += 12
    this._scheduleBodiesFlush()
  }

  // Asks the transport to tell when the chunks queued so far for a
  // response were taken to be sent (RESPONSE_DRAINED comes back)
  _queueWantDrain(requestId) {
    this._responseBodiesQueue.push({ requestId, len: RESPONSE_WANT_DRAIN, data: null })
    this._pendingBodiesBytes += 12
    this._scheduleBodiesFlush()
  }

  // Back-pressure of streamed responses.
  //
  // A response counts what write() gave the transport and is not known to
  // be sent (`_buffered`). The transport takes RESPONSE_WINDOW of a
  // response as it comes, like the kernel takes what fits a socket's send
  // buffer: only what is over that waits (writableLength), and write()
  // returns false once writableHighWaterMark waits. 'drain' follows when
  // the transport has room again, which is what holds a handler back for
  // a client that reads slowly. A client that keeps up never makes
  // write() return false: a stream piped to it is not paused and resumed
  // for every chunk.
  //
  // To count off what was sent, a mark follows the chunks of a response
  // that has half a window counted (RESPONSE_WANT_DRAIN; `_marked`: how
  // many bytes it stands for, 0 with none out). The transport answers
  // when it reaches the mark, which it does when it has room for what
  // comes after it (RESPONSE_DRAINED). One mark is out at a time, and a
  // response that stays under half a window sends none: it costs an
  // addition per write.
  //
  // Returns what write() returns.
  _wrote(res, requestId, length) {
    const buffered = (res._buffered += length)
    if (buffered < RESPONSE_WINDOW_HALF) return true
    if (res._marked === 0) {
      res._marked = buffered
      this._drains.set(requestId, res)
      this._queueWantDrain(requestId)
    }
    return buffered < RESPONSE_WINDOW + res.writableHighWaterMark
  }

  // The transport reached the mark of a response: it took what was
  // written before the mark was asked for
  _handleResponseDrained(requestId) {
    const res = this._drains.get(requestId)
    if (res === undefined) return
    const before = res._buffered
    const buffered = (res._buffered = before - res._marked)
    if (buffered >= RESPONSE_WINDOW_HALF) {
      // As much again was written meanwhile
      res._marked = buffered
      this._queueWantDrain(requestId)
    } else {
      res._marked = 0
      this._drains.delete(requestId)
    }
    // The last write() returned false, and the next one would not
    const full = RESPONSE_WINDOW + res.writableHighWaterMark
    if (before >= full && buffered < full) res._drained()
  }

  _queueDataEvent(requestId, data) {
    // What it takes of the batch buffer (see serializeResponseBodies)
    if (typeof data === 'string') this._pendingBodiesRoom += data.length * 3
    else if (data.length < APART_MIN_THREAD) this._pendingBodiesRoom += data.length
    else if (data.length >= APART_MAX) return this._queueHuge(requestId, data)
    this._responseBodiesQueue.push({
      requestId,
      len: data.length,
      data,
    })
    // Track pending bytes: requestId(8) + len(4) + data
    this._pendingBodiesBytes += data.length + 12

    // Schedule flush if not already scheduled (demand-driven)
    this._scheduleBodiesFlush()
  }

  // A Buffer of 4 GiB or more: no event says its length
  _queueHuge(requestId, data) {
    const parts = splitHuge(data)
    for (let i = 0; i < parts.length; i++) this._queueDataEvent(requestId, parts[i])
  }

  // A batch whose body events need BATCH_FULL of its buffer goes to Rust
  // once the response being written is whole, also in the middle of a
  // dispatch, where the responses otherwise wait for the handlers that
  // follow. Large responses then pass through a buffer that is reused and
  // in the CPU's cache: a batch as large as all of them does not fit the
  // one the server keeps (responseBodiesBufferSize), and gets one of its
  // own every time. Not before the end of a response: a body that leaves
  // without it is sent on its own, and its end costs another write.
  _flushedFull() {
    if (this._pendingBodiesRoom < BATCH_FULL || !this._running) return false
    this._flushResponsesNow('size')
    return true
  }

  // res.addTrailers(): flat [name, value, ...] pairs sent after the body
  _queueTrailersEvent(requestId, pairs) {
    const data = serializeHeaderBlock(pairs)
    this._responseBodiesQueue.push({ requestId, len: RESPONSE_TRAILERS, data })
    this._pendingBodiesBytes += 16 + data.length
  }

  _queueEndEvent(requestId) {
    // End is signaled by a zero-length body event
    this._responseBodiesQueue.push({
      requestId,
      len: 0,
      data: null,
    })
    // End event has fixed size: requestId(8) + len(4) = 12 bytes
    this._pendingBodiesBytes += 12
    this._cleanup(requestId)
    if (this._flushedFull()) return

    // Schedule flush if not already scheduled (demand-driven)
    this._scheduleBodiesFlush()
  }

  // =========================================================================
  // Internal: Event Loop (Split Buffer Architecture)
  // =========================================================================
  // Uses 4 parallel loops:
  // - _headersReadLoop: reads request headers from Rust (fast TTFB, 25µs)
  // - _bodiesReadLoop: reads request bodies from Rust (throughput optimized, 150µs)
  // - _headersWriteLoop: writes response headers to Rust (fast TTFB, 25µs)
  // - _bodiesWriteLoop: writes response bodies to Rust (throughput optimized, 150µs)

  _startEventLoop() {
    // Reads report through two callbacks (not promises), which can be
    // unreferenced: server.unref()
    this._native.setReadCallbacks(this._onHeadersRead, this._onBodiesRead)
    if (!this._referenced) this._native.setRef(false)
    // Start one read loop pair per shard (async - don't await, run concurrently)
    for (let shard = 0; shard < this._shards; shard++) {
      this._headersReadLoop(shard).catch((err) => console.error('Headers read loop error:', err))
      this._bodiesReadLoop(shard).catch((err) => console.error('Bodies read loop error:', err))
    }
    // Write loops are demand-driven via _scheduleHeadersFlush/_scheduleBodiesFlush
  }

  // Headers reader: one exchange loop per shard (direct-call fast path).
  // Each native call delivers the responses generated while processing the
  // previous batch AND returns the next batch of request headers, so a
  // handler that responds synchronously during dispatch costs no standalone
  // native write round trip.
  async _headersReadLoop(shard) {
    const parser = this._headerParsers[shard]
    const readBuffer = Buffer.allocUnsafe(this._requestHeadersBufferSize)
    const respHeadersBuffer = Buffer.allocUnsafe(this._responseHeadersBuffer.length)
    const respBodiesBuffer = Buffer.allocUnsafe(this._responseBodiesBuffer.length)
    let respHeaders = EMPTY_BUFFER
    let respBodies = EMPTY_BUFFER
    let lastCallTime = this._collectStats ? process.hrtime.bigint() : null

    while (this._running) {
      try {
        if (this._collectStats) lastCallTime = process.hrtime.bigint()
        const bytesRead = await this._exchange(shard, respHeaders, respBodies, readBuffer)
        respHeaders = EMPTY_BUFFER
        respBodies = EMPTY_BUFFER

        if (!this._running) break
        if (bytesRead === 0) break // EOF - shutdown

        // Calculate wait time (time spent in await waiting for data from Rust)
        const waitTimeNs = this._collectStats ? Number(process.hrtime.bigint() - lastCallTime) : 0

        // Parse headers events (and measure read/processing time)
        const parseStart = this._collectStats ? process.hrtime.bigint() : 0n
        const events = parser.parse(readBuffer.subarray(0, bytesRead), null, this._shareHeads)
        const readTimeNs = this._collectStats ? Number(process.hrtime.bigint() - parseStart) : 0

        // Record request headers batch stats (only if collection enabled)
        if (this._collectStats && events.length > 0) {
          this._stats.requestHeadersReadTime.record(readTimeNs) // Time to parse the buffer
          this._stats.requestHeadersWaitTime.record(waitTimeNs) // Time waiting for data
          this._stats.requestHeadersBatchSize.record(bytesRead)
          this._stats.requestHeadersBatchEvents.record(events.length)

          // Track read trigger - infer from batch size vs threshold
          this._stats.flushTriggers.requestHeaders.total++
          if (bytesRead >= this._requestHeadersBatchMinBytes) {
            this._stats.flushTriggers.requestHeaders.sizeThreshold++
          } else {
            this._stats.flushTriggers.requestHeaders.timeThreshold++
          }
        }

        this._dispatching = true
        this._dispatchHeaderEvents(events)
        if (this._drainTicksBeforeFlush()) {
          // Let the nextTick chains started by the handlers (node:http
          // streams emit 'end' a few ticks later) run, so the responses
          // they produce ride this exchange call too. The continuation is a
          // microtask: it runs once the whole tick queue is empty.
          await new Promise(resolveOnNextTick)
        }
        this._dispatching = false

        // Drain responses generated synchronously during dispatch into the
        // next exchange call - the fast path that skips writeResponses
        // What cannot be serialized (nothing that was queued through
        // _queueHeadersEvent) is dropped with its batch, and reported
        // below: left in its queue, it would fail every batch after it
        try {
          if (this._responseHeadersQueue.length > 0) {
            respHeaders = serializeResponseHeaders(this._responseHeadersQueue, respHeadersBuffer)
          }
          if (this._responseBodiesQueue.length > 0) {
            respBodies = serializeResponseBodies(this._responseBodiesQueue, respBodiesBuffer, this._apart)
          }
        } catch (err) {
          respHeaders = EMPTY_BUFFER
          respBodies = EMPTY_BUFFER
          this._apart.length = 0
          throw err
        } finally {
          this._responseHeadersQueue.length = 0
          this._pendingHeadersBytes = 0
          this._responseBodiesQueue.length = 0
          this._pendingBodiesBytes = 0
          this._pendingBodiesRoom = 0
        }
      } catch (err) {
        if (this._running) {
          console.error('Error in headers reader:', err)
        }
      }
    }
  }

  // exchange()/readBodies() as promises resolved by the read callbacks. A
  // pending JS promise does not keep the event loop alive, unlike the
  // native ones; each shard has one read of each kind in flight at a time
  _exchange(shard, respHeaders, respBodies, readBuffer) {
    return new Promise((resolve) => {
      this._headersWaiters[shard] = resolve
      // false: the server closed, like a read returning 0
      const apart = this._apart
      let reading
      if (apart.length === 0) reading = this._native.exchangeCb(shard, respHeaders, respBodies, readBuffer)
      else {
        // The large Buffers of these body events (see APART_MIN): Rust
        // holds them from here on
        reading = this._native.exchangeCbApart(shard, respHeaders, respBodies, apart, readBuffer)
        apart.length = 0
      }
      if (!reading) this._onHeadersRead(shard, 0)
    })
  }

  _readBodies(shard, readBuffer) {
    return new Promise((resolve) => {
      this._bodiesWaiters[shard] = resolve
      if (!this._native.readBodiesCb(shard, readBuffer)) this._onBodiesRead(shard, 0)
    })
  }

  _onHeadersRead = (shard, bytesRead) => {
    const resolve = this._headersWaiters[shard]
    this._headersWaiters[shard] = undefined
    resolve?.(bytesRead)
  }

  // `apart`: the large chunks of request bodies, each a Buffer over the
  // memory it was read into, in the order of their events
  // (REQUEST_CHUNK_APART). The event of the last may be in the next read.
  _onBodiesRead = (shard, bytesRead, apart) => {
    if (apart !== undefined) {
      const waiting = this._chunksApart[shard]
      if (waiting.length === 0) this._chunksApart[shard] = apart
      else for (let i = 0; i < apart.length; i++) waiting.push(apart[i])
    }
    const resolve = this._bodiesWaiters[shard]
    this._bodiesWaiters[shard] = undefined
    resolve?.(bytesRead)
  }

  // server.ref()/unref(): whether the server keeps the event loop alive
  _setRef(referenced) {
    this._referenced = referenced
    if (this._running) this._native.setRef(referenced)
  }

  // Whether to let the tick queue drain after dispatching a batch, before
  // sending its responses (the node:http compat layer does when handlers
  // left responses open)
  _drainTicksBeforeFlush() {
    return false
  }

  // Dispatch a parsed batch of request-head events (shared by the exchange
  // loop and the LocalEventLoop server)
  _dispatchHeaderEvents(events) {
    for (let i = 0; i < events.length; i++) this._dispatchHeaderEvent(events[i])
  }

  // One request head, in an async scope of its own (see async-scope.js).
  // `event` may be the parser's own (HeaderParser.parse with a sink):
  // nothing keeps it.
  _dispatchHeaderEvent(event) {
    this._scope.run(this._dispatchHead, this, event)
  }

  // Its handler runs, and what is already known of its body follows
  _dispatchHead(event) {
    const requestId = event.requestId
    const hasBody = event.hasBody
    try {
      this._handleRequestStart(requestId, event)

      if (!hasBody) {
        // Bodyless request: nothing arrives on the bodies stream.
        // Emit 'end' right after the handler so req.on('end') handlers
        // run synchronously within this batch.
        this._handleRequestEnd(requestId)
      } else if (this._pendingBodies.has(requestId)) {
        // Flush any pending body chunks that arrived before headers
        const pendingChunks = this._pendingBodies.get(requestId)
        this._pendingBodies.delete(requestId)

        for (let j = 0; j < pendingChunks.length; j++) {
          const chunk = pendingChunks[j]
          if (chunk.len === 0) {
            this._handleRequestEnd(requestId)
          } else {
            this._handleRequestData(requestId, chunk.data)
          }
        }
      }
    } catch (err) {
      console.error(`Error processing headers for request ${requestId}:`, err)
      this._dropRequest(requestId)
    }
  }

  // Dispatch a parsed batch of request-body events, each in an async scope
  // of its own like the heads
  _dispatchBodyEvents(events) {
    for (let i = 0; i < events.length; i++) this._scope.run(this._dispatchBodyEvent, this, events[i])
  }

  _dispatchBodyEvent(event) {
    const requestId = event.requestId

    try {
      if (event.len === REQUEST_ABORTED) {
        this._handleRequestAborted(requestId)
        return
      }
      if (event.len === CONNECTION_TIMED_OUT) {
        this._handleConnectionTimeout(requestId)
        return
      }
      if (event.len === REQUEST_TIMED_OUT) {
        this._handleRequestTimeout(requestId)
        return
      }
      if (event.len === SESSION_OPENED) {
        this._handleSessionOpened(requestId)
        return
      }
      if (event.len === SESSION_CLOSED) {
        this._handleSessionClosed(requestId)
        return
      }
      if (event.len === RESPONSE_DRAINED) {
        this._handleResponseDrained(requestId)
        return
      }
      if (event.len >= CLIENT_ERROR_MIN && event.len <= CLIENT_ERROR_MAX) {
        this._handleClientError(requestId, CLIENT_ERROR_CODES[event.len - CLIENT_ERROR_MIN] ?? CLIENT_ERROR_CODES[0])
        return
      }
      if (this._raws !== null && this._dispatchRawEvent(event)) return

      // Check if we have the request object yet (headers may not have arrived)
      if (!this._requests.has(requestId)) {
        // Buffer this body event until headers arrive. Its chunk is safe
        // to keep (see keepChunks; the local transport's are its own)
        if (!this._pendingBodies.has(requestId)) {
          this._pendingBodies.set(requestId, [])
        }
        this._pendingBodies.get(requestId).push(event)
        return
      }

      // Process body event
      if (event.len === 0) {
        // End of stream signal
        this._handleRequestEnd(requestId)
      } else {
        // Body data
        this._handleRequestData(requestId, event.data)
      }
    } catch (err) {
      console.error(`Error processing body for request ${requestId}:`, err)
      this._dropRequest(requestId)
    }
  }

  // What a raw connection received or became. Returns false for an event
  // that is not a raw connection's.
  _dispatchRawEvent(event) {
    const raw = this._raws.get(event.requestId)
    if (raw === undefined) return event.len === RAW_DRAINED || event.len === RAW_CLOSED
    if (event.len === RAW_CLOSED) {
      this._raws.delete(event.requestId)
      raw._onClosed()
    } else if (event.len === RAW_DRAINED) {
      raw._onDrained()
    } else if (event.len === 0) {
      raw._onEnd()
    } else {
      // The chunk is a view of the read buffer unless the transport hands
      // out stable ones
      raw._onData(this._stableBodyChunks ? event.data : Buffer.from(event.data))
    }
    return true
  }

  // Bodies reader: reads request bodies from split bodies stream using async/await
  // Throughput optimized (150µs), len=0 signals end-of-stream
  async _bodiesReadLoop(shard) {
    // Double-buffered like _headersReadLoop - the native round trip overlaps
    // with JS-side processing. Body chunks are views of the buffer they
    // were read into, and 'data' listeners keep them (until 'end', at
    // least): a buffer that chunks were handed out of is never read into
    // again (see keepChunks).
    const parser = this._bodyParsers[shard]
    // Chunks whose events an earlier run of the loop did not get to read
    this._chunksApart[shard].length = 0
    let readBuffer = Buffer.allocUnsafe(this._requestBodiesBufferSize)
    let backBuffer = Buffer.allocUnsafe(this._requestBodiesBufferSize)
    let lastCallTime = this._collectStats ? process.hrtime.bigint() : null

    let pendingRead = this._readBodies(shard, readBuffer)
    while (this._running) {
      try {
        if (this._collectStats) lastCallTime = process.hrtime.bigint()
        const bytesRead = await pendingRead

        if (!this._running) break
        if (bytesRead === 0) break // EOF - shutdown

        // Issue the next read into the other buffer before processing this one
        pendingRead = this._readBodies(shard, backBuffer)

        // Calculate wait time (time spent in await waiting for data from Rust)
        const waitTimeNs = this._collectStats ? Number(process.hrtime.bigint() - lastCallTime) : 0

        // Parse body events (and measure read/processing time)
        const parseStart = this._collectStats ? process.hrtime.bigint() : 0n
        const events = parser.parse(readBuffer.subarray(0, bytesRead))
        const apart = this._chunksApart[shard]
        if (apart.length > 0) takeApart(events, apart)

        // Swap buffers for the next iteration, unless the chunks took this one
        const tmp = keepChunks(events, readBuffer) ? Buffer.allocUnsafe(this._requestBodiesBufferSize) : readBuffer
        readBuffer = backBuffer
        backBuffer = tmp
        const readTimeNs = this._collectStats ? Number(process.hrtime.bigint() - parseStart) : 0

        // Record request bodies batch stats (only if collection enabled)
        if (this._collectStats && events.length > 0) {
          this._stats.requestBodiesReadTime.record(readTimeNs) // Time to parse the buffer
          this._stats.requestBodiesWaitTime.record(waitTimeNs) // Time waiting for data
          this._stats.requestBodiesBatchSize.record(bytesRead)
          this._stats.requestBodiesBatchEvents.record(events.length)

          // Track read trigger - infer from batch size vs threshold
          this._stats.flushTriggers.requestBodies.total++
          if (bytesRead >= this._requestBodiesBatchMinBytes) {
            this._stats.flushTriggers.requestBodies.sizeThreshold++
          } else {
            this._stats.flushTriggers.requestBodies.timeThreshold++
          }
        }

        this._dispatchBodyEvents(events)
      } catch (err) {
        if (this._running) {
          console.error('Error in bodies reader:', err)
        }
      }
    }
  }

  // Demand-driven flush of the responses that are not answered while
  // their request is dispatched (those ride the next exchange call): after
  // a timer, a promise, I/O. Heads and bodies go in one native call
  // (writeResponses), in which a response that is whole reaches hyper as
  // one message: one write, with a Content-Length. Sent in two calls, the
  // head would leave first and the body after it, in chunks.
  //
  // writeResponses parses and copies synchronously, so the flush buffers
  // are reused right away and response data reaches Rust in the order it
  // was written, also when one response spans several flushes.
  //
  // A head alone waits for the end of this turn of the event loop: its
  // body usually follows at once.
  _scheduleHeadersFlush() {
    if (!this._running) return
    if (this._dispatching) return // responses will ride the next exchange call
    this._flushLater()
  }

  // Past a size threshold the flush does not wait for the end of the turn,
  // only for what is running now to return: res.end(body) queues a head,
  // the body and the end, which stay together.
  _scheduleBodiesFlush() {
    if (!this._running) return
    if (this._dispatching) return // responses will ride the next exchange call
    if (
      this._pendingBodiesBytes >= this._responseBodiesBatchMinBytes ||
      this._pendingHeadersBytes >= this._responseHeadersBatchMinBytes
    ) {
      if (!this._flushSoonScheduled) {
        this._flushSoonScheduled = true
        queueMicrotask(this._flushSoon)
      }
    } else {
      this._flushLater()
    }
  }

  // Once at the end of this event loop turn, so that everything queued
  // during the turn batches together. No polling, no clock reads in the
  // hot path.
  _flushLater() {
    if (this._flushLaterScheduled) return
    this._flushLaterScheduled = true
    setImmediate(this._flushAtTurnEnd)
  }

  _flushResponsesNow(triggerReason) {
    const headerEvents = this._responseHeadersQueue.length
    const bodyEvents = this._responseBodiesQueue.length
    if (headerEvents === 0 && bodyEvents === 0) return
    const headersSize = this._pendingHeadersBytes
    const bodiesSize = this._pendingBodiesBytes
    const collect = this._collectStats
    const now = collect ? performance.now() : 0

    const apart = this._apart
    let headers = EMPTY_BUFFER
    let bodies = EMPTY_BUFFER
    try {
      if (headerEvents !== 0)
        headers = serializeResponseHeaders(this._responseHeadersQueue, this._responseHeadersBuffer)
      if (bodyEvents !== 0)
        bodies = serializeResponseBodies(this._responseBodiesQueue, this._responseBodiesBuffer, apart)
    } catch (err) {
      // Nothing that was queued through _queueHeadersEvent: dropped with
      // its batch, which would fail again with every flush after this one
      apart.length = 0
      console.error('Responses flush error:', err)
      return
    } finally {
      this._responseHeadersQueue.length = 0
      this._pendingHeadersBytes = 0
      this._responseBodiesQueue.length = 0
      this._pendingBodiesBytes = 0
      this._pendingBodiesRoom = 0
    }

    const flushStartNs = collect ? process.hrtime.bigint() : 0n
    try {
      if (apart.length === 0) this._native.writeResponses(headers, bodies)
      else {
        this._native.writeResponsesApart(headers, bodies, apart)
        apart.length = 0
      }
    } catch (err) {
      apart.length = 0
      console.error('Responses flush error:', err)
      return
    }
    if (collect) {
      const flushTimeNs = Number(process.hrtime.bigint() - flushStartNs)
      const stats = this._stats
      if (headerEvents > 0) {
        stats.responseHeadersFlushTime.record(flushTimeNs)
        stats.responseHeadersBatchSize.record(headersSize)
        stats.responseHeadersBatchEvents.record(headerEvents)
        stats.responseHeadersWaitTime.record(Math.round((now - this._lastHeadersFlushTime) * 1_000_000))
        stats.flushTriggers.responseHeaders.total++
        if (triggerReason === 'size') stats.flushTriggers.responseHeaders.sizeThreshold++
        else stats.flushTriggers.responseHeaders.timeThreshold++
        this._lastHeadersFlushTime = now
      }
      if (bodyEvents > 0) {
        stats.responseBodiesFlushTime.record(flushTimeNs)
        stats.responseBodiesBatchSize.record(bodiesSize)
        stats.responseBodiesBatchEvents.record(bodyEvents)
        stats.responseBodiesWaitTime.record(Math.round((now - this._lastBodiesFlushTime) * 1_000_000))
        stats.flushTriggers.responseBodies.total++
        if (triggerReason === 'size') stats.flushTriggers.responseBodies.sizeThreshold++
        else stats.flushTriggers.responseBodies.timeThreshold++
        this._lastBodiesFlushTime = now
      }
    }
  }

  _processEvent(event) {
    const { requestId, eventType } = event

    switch (eventType) {
      case 'RequestStart':
        this._handleRequestStart(requestId, event)
        break

      case 'RequestData':
        this._handleRequestData(requestId, event.body)
        break

      case 'RequestEnd':
        this._handleRequestEnd(requestId)
        break

      default:
        console.warn(`Unknown event type: ${eventType}`)
    }
  }

  _handleRequestStart(id, event) {
    // Checked here, and not in a method of the local server around this
    // one: that costs every request a call (3% of a hello world)
    if ((event.special & SPECIAL_OVERFLOW) !== 0) return this._refuseHead(id)
    const { method, url, rawHeaders } = event

    // Create Request and Response objects
    const req = new Request(
      id,
      method,
      url,
      rawHeaders,
      event.isH3 ? '3.0' : event.isH2 ? '2.0' : event.isHttp10 ? '1.0' : '1.1',
      event.sharedHeaders === true,
    )
    const res = new Response(id, this) // Pass server reference
    req._response = res
    if (this._requestTimeoutMs > 0) req._created = Date.now()

    // A request is registered while something may still come for it. One
    // without a body whose handler answers before it returns never is:
    // nothing follows its head (_cleanup knows it by _answering).
    const bodyless = event.hasBody !== true
    const answering = this._answering
    if (bodyless) this._answering = id
    else this._requests.set(id, req)

    // Emit 'request' event and invoke handler
    try {
      // Nothing to call without a listener
      if (this._eventsCount > 0) this.emit('request', req, res)
      this._handler(req, res)
    } catch (err) {
      console.error('Handler error:', err)
      if (!res._ended) {
        if (!res._headersSent) {
          res.statusCode = 500
          res.setHeader('content-type', 'text/plain')
          res.end('Internal Server Error')
        } else {
          // Headers already on the wire - all we can do is terminate the
          // response so the client is not left hanging until the timeout
          res.end()
        }
      }
    }
    if (!res._ended) {
      this._leftOpen = true
      if (bodyless) this._requests.set(id, req)
    }
    if (bodyless) this._answering = answering
  }

  _handleRequestData(id, body) {
    const req = this._requests.get(id)
    if (req) {
      req.emit('data', body)
    }
  }

  _handleRequestEnd(id) {
    const req = this._requests.get(id)
    if (req && !req._ended) {
      req._ended = true
      if (req._eventsCount > 0) req.emit('end')
      // Answered before its body was in (see _cleanup): nothing is left
      // to come for it
      if (req._response._ended) this._requests.delete(id)
    }
  }

  // A request head over maxHeaderSize, on the local transport (the thread
  // transport answers it before JS hears of it)
  _refuseHead(_id) {}

  // The response of a request is done
  _cleanup(id) {
    // Not registered yet (see _handleRequestStart)
    if (id === this._answering) return
    // Answered before its body was in: the rest of the body still comes,
    // and the request takes it, like on node:http. It is forgotten when
    // the body ends (_handleRequestEnd) or can no longer come
    // (_handleRequestAborted). Forgotten here, its chunks would be kept as
    // those of a request whose head is yet to come, for good.
    const req = this._requests.get(id)
    if (req !== undefined && !req._ended) return
    this._requests.delete(id)
  }

  // A connection sent no complete request head in time: the transport took
  // it over, and it gets node:http's 408 (id is the raw connection's)
  _handleConnectionTimeout(id) {
    this._rawWrite(id, REQUEST_TIMEOUT_RESPONSE)
    this._rawDestroy(id)
  }

  // What a client sent is no request (see CLIENT_ERROR_CODES): the
  // transport took its connection, and it gets node:http's answer (id is
  // the raw connection's)
  _handleClientError(id, [code]) {
    this._rawWrite(id, code === 'HPE_HEADER_OVERFLOW' ? HEADER_OVERFLOW_RESPONSE : BAD_REQUEST_RESPONSE)
    this._rawDestroy(id)
  }

  // What the server's listeners ask of its connections (the FEATURE_* bits
  // of src/lib.rs)
  _setFeatures(features) {
    this._native?.setFeatures(features)
  }

  // Interim responses (their bytes) ahead of the response of request `id`
  _writeInterim(id, data) {
    this._native.writeInterim(id, data)
  }

  // Starts reading the body of a request whose body waited ('checkContinue')
  _readBody(id) {
    this._native.readBody(id)
  }

  // Returns how many bytes are queued for the connection with these
  _rawWrite(id, data) {
    return this._native.rawWrite(id, data)
  }

  // Takes the connection of an 'upgrade' or 'connect' request, which
  // `socket` (see _raws) reads from now on. Returns what came with the
  // request head and the client's address, or null if it is gone.
  _rawTake(id, socket) {
    const taken = this._native.rawTake(id)
    if (taken === null) return null
    if (this._raws === null) this._raws = new Map()
    this._raws.set(id, socket)
    return taken
  }

  // Asks for _onDrained() once everything written is sent. Returns true if
  // it is already (and then nothing is told).
  _rawWantDrain(id) {
    return this._native.rawWantDrain(id)
  }

  _rawPause(id, paused) {
    this._native.rawPause(id, paused)
  }

  // Stops reading the body of a request, or reads it again (the node:http
  // compat layer, for a request nobody reads)
  _pauseBody(id, paused) {
    this._native.pauseBody(id, paused)
  }

  // Forgets a request whose listener threw
  _dropRequest(id) {
    this._requests.delete(id)
  }

  _rawEnd(id) {
    this._native.rawEnd(id)
  }

  _rawDestroy(id) {
    this._native.rawDestroy(id)
  }

  // HTTP/2 sessions: only node:http2 compat servers ask for them
  _handleSessionOpened(id) {}

  _handleSessionClosed(id) {}

  _sessionClose(id) {
    this._native.sessionClose(id)
  }

  _sessionDestroy(id) {
    this._native.sessionDestroy(id)
  }

  // A request did not arrive in full in time: 408 if not answered yet
  _handleRequestTimeout(id) {
    const res = this._requests.get(id)?._response
    if (res && !res._headersSent) {
      res.statusCode = 408
      res.setHeader('connection', 'close')
      res.end()
    }
  }

  // The client went away (or the transport answered on its own) before the
  // response was complete
  _handleRequestAborted(id) {
    this._pendingBodies.delete(id)
    if (this._drains.size !== 0) this._drains.delete(id)
    const req = this._requests.get(id)
    if (req === undefined) return
    const res = req._response
    this._requests.delete(id)
    // The response went out whole, and what is cut short is the rest of a
    // body it did not wait for: nothing to tell, like on node:http
    if (res._ended) return
    req.emit('aborted')
    req.emit('close')
    res.emit('close')
  }
}

/**
 * Create a new HTTP server
 * @param {function} handler - Request handler function(req, res)
 * @returns {Server}
 */
function createServer(handler, options) {
  return new Server(handler, options)
}

module.exports = {
  createServer,
  Server,
  Request,
  Response,
  // Split buffer parsers
  HeaderParser,
  BodyParser,
  REQUEST_CHUNK_APART,
  REQUEST_APART_MIN,
  BODY_MARKER_MIN,
  lowerCaseName,
  // Response serializers
  serializeResponseHeaders,
  serializeResponseBodies,
  // What the serializers are made of, for servers that write their
  // responses themselves (local-batched.js)
  headerListSize,
  writeHeaderList,
  writeString,
  writeId,
  serializeHeaderBlock,
  RESPONSE_TRAILERS,
  RESPONSE_RESET,
  RESPONSE_CHUNK_APART,
  RESPONSE_WANT_DRAIN,
  RESPONSE_DRAINED,
  RESPONSE_WINDOW,
  goesApart,
  splitHuge,
  APART_MAX,
  MAX_HEADER_NAME_LENGTH,
  MAX_RESPONSE_HEADERS,
  checkHeaderList,
  nameTooLong,
  tooManyHeaders,
  // Statistics and configuration
  BatchStats,
  DEFAULT_OPTIONS,
}
