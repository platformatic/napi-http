import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { Agent, createServer as createNodeServer, request } from 'node:http'
import { once } from 'node:events'

const require = createRequire(import.meta.url)
const { createServer } = require('../lib/batched.js')
const compat = require('../compat')

// A request that comes alone is answered right away. The thread transport
// gathers the requests that arrive together into one call to JS, but it
// does not hold one back to wait for others: a timer is far too coarse for
// that (tokio's has a resolution of a millisecond, and a request on a
// connection of its own took 1.3 ms where node:http takes 0.04).
//
// Times differ from one machine to the next, so node:http on the same
// machine is the measure. A request here crosses to the JavaScript thread
// and back, which takes up to four times what node:http does on a small
// machine (Windows in CI); the wait was a millisecond on top of that.
// Twice the median of node:http and three quarters of a millisecond are
// allowed.

const echo = (req, res) => {
  let size = 0
  req.on('data', (chunk) => (size += chunk.length))
  req.on('end', () => res.end(`received ${size}`))
}

// The median time, in milliseconds, of requests sent one after the other
// on one connection
async function median(port, body) {
  const agent = new Agent({ keepAlive: true, maxSockets: 1 })
  const one = async () => {
    const req = request({ port, host: '127.0.0.1', agent, method: body === null ? 'GET' : 'POST' })
    req.end(body ?? undefined)
    const [res] = await once(req, 'response')
    let text = ''
    for await (const chunk of res) text += chunk
    return text
  }
  const times = []
  try {
    for (let i = 0; i < 150; i++) {
      const start = performance.now()
      assert.strictEqual(await one(), `received ${body === null ? 0 : body.length}`)
      // The first ones open the connection and warm the code up
      if (i >= 30) times.push(performance.now() - start)
    }
  } finally {
    agent.destroy()
  }
  return times.sort((a, b) => a - b)[times.length >> 1]
}

const servers = {
  'thread transport': () => createServer(echo),
  'compat layer': () => compat.createThreadServer(echo),
}

for (const [name, create] of Object.entries(servers)) {
  for (const [what, body] of [
    ['GET', null],
    ['POST', Buffer.alloc(1024, 'x')],
  ] as const) {
    test(`${name}: a ${what} on a connection of its own does not wait for others`, async (t) => {
      const reference = createNodeServer(echo)
      reference.listen(0, '127.0.0.1')
      await once(reference, 'listening')
      t.after(() => reference.close())
      const server = create()
      if (name === 'compat layer') {
        server.listen(0, '127.0.0.1')
        await once(server, 'listening')
      } else await server.listen(0, '127.0.0.1')
      t.after(() => server.close())

      const expected = await median(reference.address().port, body)
      const actual = await median(server.address().port, body)
      assert.ok(
        actual <= expected * 2 + 0.75,
        `median of ${actual.toFixed(3)} ms, node:http takes ${expected.toFixed(3)} ms`,
      )
    })
  }
}
