'use strict'

// EXPERIMENT: node:http compatible request and response objects on top of
// the batched transports. createServer() uses the tokio thread transport
// (batched.js), createLocalServer() the LocalEventLoop one
// (local-batched.js, Unix only). Handlers get an IncomingMessage (a
// Readable) and a ServerResponse with the node:http API; req.socket and
// res.socket are a FakeSocket created on first access.

const { Server } = require('../batched.js')
const { LocalBatchedServer } = require('../local-batched.js')
const { FakeSocket, IncomingMessage, ServerResponse, withNodeCompat } = require('./server.js')
const { OutgoingMessage } = require('./outgoing.js')
const { STATUS_CODES } = require('./common.js')

const CompatServer = withNodeCompat(Server)
const LocalCompatServer = withNodeCompat(LocalBatchedServer)

function noop() {}

// node:http signature: createServer([options][, requestListener])
function args(options, handler) {
  if (typeof options === 'function') {
    handler = options
    options = {}
  }
  return [handler ?? noop, options ?? {}]
}

function createServer(options, handler) {
  return new CompatServer(...args(options, handler))
}

function createLocalServer(options, handler) {
  return new LocalCompatServer(...args(options, handler))
}

module.exports = {
  CompatServer,
  LocalCompatServer,
  FakeSocket,
  IncomingMessage,
  OutgoingMessage,
  ServerResponse,
  STATUS_CODES,
  createServer,
  createLocalServer,
}
