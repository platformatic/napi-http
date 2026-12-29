'use strict'

// Which transport a server runs on.
//
// - 'local': tokio on the thread's own event loop, which libuv drives
//   (local-batched.js). Requests and responses cross no thread. Unix only:
//   tokio has nothing libuv can wait on under Windows.
// - 'thread': tokio on threads of its own (batched.js). Everywhere.
//
// The local transport is the default where it exists: it is the faster of
// the two, also with cores to spare (see benchmarks/README.md). A server
// gets another with its `transport` option, a process with
// NAPI_HTTP_TRANSPORT.
const TRANSPORTS = ['local', 'thread']
const HAS_LOCAL = process.platform !== 'win32'

// The transport for what was asked of a server (undefined: nothing)
function resolveTransport(asked) {
  const transport = asked ?? (process.env.NAPI_HTTP_TRANSPORT || (HAS_LOCAL ? 'local' : 'thread'))
  if (!TRANSPORTS.includes(transport)) {
    throw new TypeError(`Unknown transport '${transport}': expected 'local' or 'thread'`)
  }
  if (transport === 'local' && !HAS_LOCAL) {
    throw new Error("The local transport does not exist on Windows: use 'thread'")
  }
  return transport
}

module.exports = { resolveTransport, TRANSPORTS }
