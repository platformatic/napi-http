'use strict'

// Helpers that node:http takes from node internals (_http_common,
// internal/errors, internal/validators), copied from Node.js lib/ so the
// compat classes run on any Node.js version.

const { STATUS_CODES } = require('http')

// From lib/_http_common.js
// Valid chars: ^_`a-zA-Z-0-9!#$%&'*+.|~
// Based on RFC 7230 Section 3.2.6 token definition
const tokenRegExp = /^[\^_`a-zA-Z\-0-9!#$%&'*+.|~]+$/
const validTokenChars = new Uint8Array([
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0, // 0-15
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0, // 16-31
  0,
  1,
  0,
  1,
  1,
  1,
  1,
  1,
  0,
  0,
  1,
  1,
  0,
  1,
  1,
  0, // 32-47 (!"#$%&'()*+,-./)
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  0,
  0,
  0,
  0,
  0,
  0, // 48-63 (0-9:;<=>?)
  0,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1, // 64-79 (@A-O)
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  0,
  0,
  0,
  1,
  1, // 80-95 (P-Z[\]^_)
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1, // 96-111 (`a-o)
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  1,
  0,
  1,
  0,
  1,
  0, // 112-127 (p-z{|}~)
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0, // 128-143
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0, // 144-159
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0, // 160-175
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0, // 176-191
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0, // 192-207
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0, // 208-223
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0, // 224-239
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0,
  0, // 240-255
])

function checkIsHttpToken(val) {
  if (val.length >= 10) {
    return tokenRegExp.test(val)
  }

  if (val.length === 0) return false

  // Use lookup table for short strings, regex for longer ones
  for (let i = 0; i < val.length; i++) {
    if (!validTokenChars[val.charCodeAt(i)]) {
      return false
    }
  }
  return true
}

// Strict header value regex per RFC 7230 (original/default behavior)
const strictHeaderCharRegex = /[^\t\x20-\x7e\x80-\xff]/
// Lenient header value regex per Fetch spec
// eslint-disable-next-line no-control-regex
const lenientHeaderCharRegex = /[\x00\x0a\x0d]|[^\x00-\xff]/

function checkInvalidHeaderChar(val, lenient = false) {
  const regex = lenient ? lenientHeaderCharRegex : strictHeaderCharRegex
  return regex.test(val)
}

const chunkExpression = /(?:^|\W)chunked(?:$|\W)/i
const continueExpression = /(?:^|\W)100-continue(?:$|\W)/i

// From lib/internal/errors.js: the subset of codes node:http throws, with
// the same classes, codes and messages
const codes = {}

function E(code, message, Base) {
  codes[code] = class NodeError extends Base {
    constructor(...args) {
      super(typeof message === 'function' ? message(...args) : format(message, args))
      this.code = code
    }

    get name() {
      return `${Base.name} [${code}]`
    }

    toString() {
      return `${Base.name} [${code}]: ${this.message}`
    }
  }
}

function format(message, args) {
  let i = 0
  return message.replace(/%s/g, () => String(args[i++]))
}

E('ERR_HTTP_BODY_NOT_ALLOWED', 'Adding content for this request method or response status is not allowed.', Error)
E(
  'ERR_HTTP_CONTENT_LENGTH_MISMATCH',
  "Response body's content-length of %s byte(s) does not match the content-length of %s byte(s) set in header",
  Error,
)
E('ERR_HTTP_HEADERS_SENT', 'Cannot %s headers after they are sent to the client', Error)
E('ERR_HTTP_INVALID_HEADER_VALUE', 'Invalid value "%s" for header "%s"', TypeError)
E('ERR_HTTP_INVALID_STATUS_CODE', 'Invalid status code: %s', RangeError)
E('ERR_HTTP_SOCKET_ASSIGNED', 'ServerResponse has an already assigned socket', Error)
E('ERR_HTTP_SOCKET_ENCODING', 'Changing the socket encoding is not allowed per RFC7230 Section 3.', Error)
E('ERR_HTTP_TRAILER_INVALID', 'Trailers are invalid with this transfer encoding', Error)
E(
  'ERR_INVALID_ARG_TYPE',
  (name, expected, actual) =>
    `The "${name}" argument must be one of type ${[].concat(expected).join(', ')}. Received ${describe(actual)}`,
  TypeError,
)
E('ERR_INVALID_ARG_VALUE', (name, value, reason = 'is invalid') => `The argument '${name}' ${reason}.`, TypeError)
E(
  'ERR_INVALID_CHAR',
  (name, field = undefined) => {
    let msg = `Invalid character in ${name}`
    if (field !== undefined) {
      msg += ` ["${field}"]`
    }
    return msg
  },
  TypeError,
)
E('ERR_INVALID_HTTP_TOKEN', '%s must be a valid HTTP token ["%s"]', TypeError)
E('ERR_METHOD_NOT_IMPLEMENTED', 'The %s method is not implemented', Error)
E('ERR_STREAM_ALREADY_FINISHED', 'Cannot call %s after a stream was finished', Error)
E('ERR_STREAM_CANNOT_PIPE', 'Cannot pipe, not readable', Error)
E('ERR_STREAM_DESTROYED', 'Cannot call %s after a stream was destroyed', Error)
E('ERR_STREAM_NULL_VALUES', 'May not write null values to stream', TypeError)
E('ERR_STREAM_WRITE_AFTER_END', 'write after end', Error)
E('ERR_SERVER_NOT_RUNNING', 'Server is not running.', Error)
E(
  'ERR_SOCKET_BAD_PORT',
  (name, port) => `${name} should be >= 0 and < 65536. Received ${typeof port} (${JSON.stringify(port)}).`,
  RangeError,
)
E('ERR_SERVER_ALREADY_LISTEN', 'Listen method has been called more than once without closing.', Error)
E('ERR_UNKNOWN_ENCODING', 'Unknown encoding: %s', TypeError)

function describe(value) {
  if (value == null) return ` ${value}`
  if (typeof value === 'function') return `function ${value.name}`
  if (typeof value === 'object') return `an instance of ${value.constructor?.name ?? 'Object'}`
  return `type ${typeof value} (${String(value).slice(0, 25)})`
}

// From lib/internal/validators.js
function validateString(value, name) {
  if (typeof value !== 'string') throw new codes.ERR_INVALID_ARG_TYPE(name, 'string', value)
}

function validateInteger(value, name, min, max) {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new codes.ERR_INVALID_ARG_VALUE(name, value, `must be an integer >= ${min} && <= ${max}`)
  }
}

module.exports = {
  STATUS_CODES,
  checkIsHttpToken,
  checkInvalidHeaderChar,
  chunkExpression,
  continueExpression,
  codes,
  validateString,
  validateInteger,
}
