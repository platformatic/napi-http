'use strict'

// The package's entry: createServer() on the transport of the platform
// (see transport.js), and what batched.js exports. The transports
// themselves are in batched.js (thread) and local-batched.js (local).
const batched = require('./batched.js')
const { resolveTransport } = require('./transport.js')

/**
 * Create a new HTTP server on the thread transport
 * @param {function} handler - Request handler function(req, res)
 * @param {object} [options]
 * @returns {Server}
 */
const createThreadServer = batched.createServer

/**
 * Create a new HTTP server on the local transport (Unix only)
 * @param {function} handler - Request handler function(req, res)
 * @param {object} [options]
 * @returns {Server}
 */
function createLocalServer(handler, options) {
  resolveTransport('local')
  // Loaded when asked for: its native half does not exist on Windows
  return require('./local-batched.js').createLocalBatchedServer(handler, options)
}

/**
 * Create a new HTTP server
 * @param {function} handler - Request handler function(req, res)
 * @param {object} [options] - `transport`: 'local' or 'thread' (default:
 *   NAPI_HTTP_TRANSPORT, or 'local' where it exists)
 * @returns {Server}
 */
function createServer(handler, options) {
  return resolveTransport(options?.transport) === 'local'
    ? createLocalServer(handler, options)
    : createThreadServer(handler, options)
}

module.exports = {
  ...batched,
  createServer,
  createThreadServer,
  createLocalServer,
}
