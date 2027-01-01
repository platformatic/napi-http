'use strict'
// The async scope in which a server hands a request to JavaScript.
//
// A batch brings many requests, and their handlers run one after the other
// in one turn of the event loop. On node:http each request is dispatched
// from the callback of its own socket, so each starts in the async context
// of that connection, which comes from the call to listen(), and leaves
// nothing behind for the next: what a handler does to the context with
// AsyncLocalStorage.enterWith() ends with it. Here every dispatch runs
// inside an AsyncResource that was made in listen(), for the same two
// things.
const { AsyncResource, AsyncLocalStorage } = require('node:async_hooks')

// Where AsyncLocalStorage keeps its stores on the resource that is
// executing (Node.js 22 without --experimental-async-context-frame), a
// store entered in one scope of a resource is still there in the next
// scope of that resource. A dispatch then needs a resource of its own.
const STORES_STAY_ON_RESOURCE = (() => {
  const storage = new AsyncLocalStorage()
  const resource = new AsyncResource('napi-http.probe')
  resource.runInAsyncScope(() => storage.enterWith(true))
  const stays = resource.runInAsyncScope(() => storage.getStore()) === true
  storage.disable()
  return stays
})()

const childOf = (type) => new AsyncResource(type)

class RequestScope {
  // Captures the async context of the caller: make it in listen()
  constructor(type) {
    this._type = type
    this._resource = new AsyncResource(type)
  }
}

// fn.call(thisArg, arg), in the scope
RequestScope.prototype.run = STORES_STAY_ON_RESOURCE
  ? function run(fn, thisArg, arg) {
      // A resource made in the scope of listen() starts with its stores
      return this._resource.runInAsyncScope(childOf, undefined, this._type).runInAsyncScope(fn, thisArg, arg)
    }
  : function run(fn, thisArg, arg) {
      return this._resource.runInAsyncScope(fn, thisArg, arg)
    }

module.exports = { RequestScope }
