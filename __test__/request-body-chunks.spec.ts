import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { createHash } from 'node:crypto'

const require = createRequire(import.meta.url)

// The LocalEventLoop transports are Unix-only
const local = process.platform !== 'win32'
const impls = {
  exchange: require('../lib/batched.js').createServer,
  ...(local
    ? {
        'local batched': require('../lib/local-batched.js').createLocalBatchedServer,
        local: require('../lib/local.js').createLocalServer,
      }
    : {}),
}

// A body whose every line says where it is: bytes that end up in the wrong
// place cannot look right
function numbered(lines, tag) {
  let body = ''
  for (let i = 0; i < lines; i++) body += `${tag}${String(i).padStart(8, '0')}\n`
  return body
}

const sha = (data) => createHash('sha256').update(data).digest('hex')

for (const [name, createServer] of Object.entries(impls)) {
  // The handler keeps the chunks until 'end', like every body reader does
  async function start(t) {
    const server = createServer((req, res) => {
      const chunks = []
      req.on('data', (chunk) => chunks.push(chunk))
      req.on('end', () => {
        const body = Buffer.concat(chunks)
        res.setHeader('x-chunks', String(chunks.length))
        res.end(`${body.length} ${sha(body)}`)
      })
    })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return `http://127.0.0.1:${server.address().port}/`
  }

  test(`${name}: chunks of a request body kept until 'end' keep their bytes`, async (t) => {
    const url = await start(t)
    // From one read to many
    for (const lines of [10, 1000, 10_000, 100_000]) {
      for (let round = 0; round < 3; round++) {
        const body = numbered(lines, `r${round}-`)
        const response = await fetch(url, { method: 'POST', body })
        assert.strictEqual(await response.text(), `${body.length} ${sha(body)}`, `${lines} lines, round ${round}`)
      }
    }
  })

  test(`${name}: kept chunks of concurrent request bodies do not mix`, async (t) => {
    const url = await start(t)
    for (let round = 0; round < 3; round++) {
      const bodies = Array.from({ length: 16 }, (_, i) => numbered(2000 + i * 1500, `c${i}-`))
      const texts = await Promise.all(bodies.map(async (body) => (await fetch(url, { method: 'POST', body })).text()))
      assert.deepStrictEqual(
        texts,
        bodies.map((body) => `${body.length} ${sha(body)}`),
      )
    }
  })

  test(`${name}: a chunk kept after its request ended keeps its bytes`, async (t) => {
    const kept = []
    const server = createServer((req, res) => {
      req.on('data', (chunk) => kept.push([chunk, Buffer.from(chunk)]))
      req.on('end', () => res.end('ok'))
    })
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    const url = `http://127.0.0.1:${server.address().port}/`
    for (let i = 0; i < 40; i++) {
      const response = await fetch(url, { method: 'POST', body: numbered(1 + i * 300, `k${i}-`) })
      assert.strictEqual(await response.text(), 'ok')
    }
    assert.ok(kept.length >= 40)
    for (const [chunk, copy] of kept) assert.ok(chunk.equals(copy), 'a chunk changed after it was delivered')
  })
}
