'use strict'

// EXPERIMENT: node:http compatible request and response objects on top of
// the batched transports. createServer() uses the transport of the
// platform (../transport.js: the local one where it exists, or what its
// `transport` option or NAPI_HTTP_TRANSPORT say); createThreadServer() the
// tokio thread transport (batched.js), createLocalServer() the
// LocalEventLoop one (local-batched.js, Unix only). Handlers get an
// IncomingMessage (a Readable) and a ServerResponse with the node:http
// API; req.socket and res.socket are a FakeSocket created on first access.

const { Server } = require('../lib/batched.js')
const { LocalBatchedServer } = require('../lib/local-batched.js')
const { resolveTransport } = require('../lib/transport.js')
const { FakeSocket, IncomingMessage, ServerResponse, withNodeCompat } = require('../lib/compat/server.js')
const { OutgoingMessage } = require('../lib/compat/outgoing.js')
const { STATUS_CODES } = require('../lib/compat/common.js')

const CompatServer = withNodeCompat(Server)
const LocalCompatServer = withNodeCompat(LocalBatchedServer)

// The class of the servers of a transport
function serverClass(transport) {
  return resolveTransport(transport) === 'local' ? LocalCompatServer : CompatServer
}


// node:http signature: createServer([options][, requestListener])
function args(options, handler) {
  if (typeof options === 'function') {
    handler = options
    options = {}
  }
  return [handler, options ?? {}]
}

// http.createServer() and https.createServer(): HTTP/1.1 only, like the
// ones of node:http. An application written for them has requestTimeout
// against slow requests, which is of HTTP/1.1, and does not expect HTTP/2.
function http1Args(options, handler) {
  const [h, o] = args(options, handler)
  return [h, { ...o, http2: o.http2 === true }]
}

function createThreadServer(options, handler) {
  return new CompatServer(...http1Args(options, handler))
}

function createServer(options, handler) {
  const [h, o] = http1Args(options, handler)
  return new (serverClass(o.transport))(h, o)
}

function createLocalServer(options, handler) {
  return new LocalCompatServer(...http1Args(options, handler))
}

// node:http2's compat API, http2.createServer() and createSecureServer():
// HTTP/2 connections are sessions (the server emits 'session') and
// requests get req.stream. With key and cert, HTTP/2 is offered over ALPN;
// without, clients speak h2c with prior knowledge (or HTTP/1.1)
function http2Args(options, handler) {
  const [h, o] = args(options, handler)
  return [h, { ...o, http2: true }]
}

function createThreadHttp2Server(options, handler) {
  return new CompatServer(...http2Args(options, handler))
}

function createHttp2Server(options, handler) {
  const [h, o] = http2Args(options, handler)
  return new (serverClass(o.transport))(h, o)
}

function createLocalHttp2Server(options, handler) {
  return new LocalCompatServer(...http2Args(options, handler))
}

module.exports = {
  CompatServer,
  LocalCompatServer,
  FakeSocket,
  IncomingMessage,
  OutgoingMessage,
  ServerResponse,
  STATUS_CODES,
  serverClass,
  createServer,
  createThreadServer,
  createLocalServer,
  createHttp2Server,
  createThreadHttp2Server,
  createLocalHttp2Server,
}
