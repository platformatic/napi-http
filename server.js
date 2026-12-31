'use strict'

// The package's entry: createServer() on the transport of the platform
// (see lib/transport.js), and what lib/batched.js exports. The transports
// themselves are in lib/batched.js (thread) and lib/local-batched.js (local).
const batched = require('./lib/batched.js')
const { resolveTransport } = require('./lib/transport.js')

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
  return require('./lib/local-batched.js').createLocalBatchedServer(handler, options)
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
