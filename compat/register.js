'use strict'

// EXPERIMENT: preload that serves every node:http and node:https server of
// an application through the compat objects, without changing its code:
//
//   node -r napi-http/compat/register app.js
//
// http.createServer(), https.createServer(), http2.createServer() and
// http2.createSecureServer() (and so Express's app.listen() and Fastify)
// return compat servers.
//
// - NAPI_HTTP_TRANSPORT=local uses the LocalEventLoop transport, which
//   runs all of a thread's servers on one event loop driven by libuv; the
//   default is the thread transport.
// - http.IncomingMessage, http.OutgoingMessage and http.ServerResponse
//   become the compat classes, because frameworks such as Express build
//   their request and response prototypes on them when they load, and
//   modules like cookies call http.OutgoingMessage.prototype methods. A
//   response built by hand on the compat class, with no compat server
//   behind it (light-my-request, which is Fastify's inject()), behaves like
//   node's own. NAPI_HTTP_COMPAT_CLASSES=0 keeps node's classes.

const http = require('http')
const https = require('https')
const http2 = require('http2')
const compat = require('./index.js')

const local = process.env.NAPI_HTTP_TRANSPORT === 'local'
const create = local ? compat.createLocalServer : compat.createServer
const createHttp2 = local ? compat.createLocalHttp2Server : compat.createHttp2Server

function createServer(options, handler) {
  return create(options, handler)
}

// new http.Server() / http.Server() like http.createServer()
function Server(options, handler) {
  return create(options, handler)
}
Server.prototype = compat.CompatServer.prototype

http.createServer = createServer
https.createServer = createServer
http.Server = Server
https.Server = Server

http2.createServer = createHttp2
http2.createSecureServer = createHttp2

if (process.env.NAPI_HTTP_COMPAT_CLASSES !== '0') {
  replaceClass('IncomingMessage', compat.IncomingMessage)
  replaceClass('OutgoingMessage', compat.OutgoingMessage)
  replaceClass('ServerResponse', compat.ServerResponse)
}

// Swaps the class, keeping instanceof true for node's own instances (the
// responses of http.request(), for example)
function replaceClass(name, Compat) {
  const Native = http[name]
  Object.defineProperty(Compat, Symbol.hasInstance, {
    __proto__: null,
    configurable: true,
    value(object) {
      return Function.prototype[Symbol.hasInstance].call(this, object) || (this === Compat && object instanceof Native)
    },
  })
  http[name] = Compat
}
