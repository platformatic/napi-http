// Client benchmark: the LocalEventLoop agent (agent.js) against undici's
// own Agent, on one core. Each of CONNECTIONS loops sends requests back to
// back, spread over the ORIGINS (comma separated). Start one server per
// origin on other cores, and pin this process to a core of its own:
//
//   PORT=3012 IMPL=localb HANDLER=hello taskset -c 1 node benchmarks/local-vs-batched.mjs &
//   IMPL=napi ORIGINS=http://127.0.0.1:3012 taskset -c 0 node benchmarks/client.mjs
//
// IMPL: napi | undici
// MODE: request (undici.request + body.text()), dispatch (a bare handler,
//       the transport alone), fetch (undici.fetch + text()), post (request
//       with a small JSON body)
// DURATION and WARMUP in seconds. Prints one JSON line.
import { createRequire } from 'node:module'
const require = createRequire(import.meta.url)
const undici = require('undici')

const impl = process.env.IMPL || 'napi'
const mode = process.env.MODE || 'request'
const connections = parseInt(process.env.CONNECTIONS || '64', 10)
const duration = parseFloat(process.env.DURATION || '10') * 1000
const warmup = parseFloat(process.env.WARMUP || '2') * 1000
const origins = (process.env.ORIGINS || 'http://127.0.0.1:3012').split(',')
const path = process.env.REQUEST_PATH || '/'

// Connections per origin, so both agents open the same number of sockets
const perOrigin = Math.ceil(connections / origins.length)
const dispatcher =
  impl === 'undici'
    ? new undici.Agent({ connections: perOrigin, pipelining: 1, allowH2: false })
    : new (require('../agent.js').Agent)({ connections: perOrigin })

let completed = 0
let failed = 0
let bytes = 0
let running = true

const payload = JSON.stringify({ hello: 'world', numbers: [1, 2, 3], nested: { ok: true } })

async function requestLoop(origin) {
  const url = origin + path
  while (running) {
    try {
      const { body } = await undici.request(url, { dispatcher })
      bytes += (await body.text()).length
      completed++
    } catch {
      failed++
    }
  }
}

async function postLoop(origin) {
  const url = origin + path
  const options = { dispatcher, method: 'POST', headers: { 'content-type': 'application/json' }, body: payload }
  while (running) {
    try {
      const { body } = await undici.request(url, options)
      bytes += (await body.text()).length
      completed++
    } catch {
      failed++
    }
  }
}

async function fetchLoop(origin) {
  const url = origin + path
  while (running) {
    try {
      const response = await undici.fetch(url, { dispatcher })
      bytes += (await response.text()).length
      completed++
    } catch {
      failed++
    }
  }
}

// No Readable, no promise: what the dispatcher itself costs
function dispatchLoop(origin) {
  return new Promise((resolve) => {
    const options = { origin, path, method: 'GET' }
    const handler = {
      onRequestStart() {},
      onResponseStart() {},
      onResponseData(_controller, chunk) {
        bytes += chunk.length
      },
      onResponseEnd() {
        completed++
        next()
      },
      onResponseError() {
        failed++
        // Not from inside the failed dispatch
        setImmediate(next)
      },
    }
    function next() {
      if (!running) return resolve()
      dispatcher.dispatch(options, handler)
    }
    next()
  })
}

const loop = { request: requestLoop, post: postLoop, fetch: fetchLoop, dispatch: dispatchLoop }[mode]
const loops = Array.from({ length: connections }, (_, i) => loop(origins[i % origins.length]))

await new Promise((resolve) => setTimeout(resolve, warmup))
const startCompleted = completed
const startCpu = process.cpuUsage()
const startTime = process.hrtime.bigint()
await new Promise((resolve) => setTimeout(resolve, duration))
const elapsed = Number(process.hrtime.bigint() - startTime) / 1e9
const cpu = process.cpuUsage(startCpu)
const requests = completed - startCompleted
running = false
await Promise.all(loops)
await dispatcher.close()

console.log(
  JSON.stringify({
    impl,
    mode,
    connections,
    requestsPerSecond: Math.round(requests / elapsed),
    // Requests per second of CPU the client used: what one core can do
    requestsPerCpuSecond: Math.round(requests / ((cpu.user + cpu.system) / 1e6)),
    userCpu: +(cpu.user / 1e6 / elapsed).toFixed(2),
    systemCpu: +(cpu.system / 1e6 / elapsed).toFixed(2),
    failed,
    rss: Math.round(process.memoryUsage().rss / 1024 / 1024),
  }),
)
