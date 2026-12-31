import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'
import { once } from 'node:events'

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

// The header lines of the response to one GET, as they are on the wire
// (without the status line and what the transport adds itself)
async function headerLines(port, path = '/') {
  const socket = connect(port, '127.0.0.1')
  socket.setEncoding('latin1')
  let received = ''
  socket.on('data', (chunk) => (received += chunk))
  socket.write(`GET ${path} HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n`)
  await once(socket, 'close')
  const head = received.slice(0, received.indexOf('\r\n\r\n'))
  return head
    .split('\r\n')
    .slice(1)
    .filter((line) => !/^(date|content-length|connection|transfer-encoding):/i.test(line))
}

for (const [name, createServer] of Object.entries(impls)) {
  async function start(t, handler) {
    const server = createServer(handler)
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return server.address().port
  }

  test(`${name}: response headers go out in the order they were first set`, async (t) => {
    const port = await start(t, (req, res) => {
      res.setHeader('X-First', '1')
      res.setHeader('X-Second', '2')
      res.setHeader('X-Third', '3')
      // Replaced where it is, whatever the case of the name
      res.setHeader('x-SECOND', 'two')
      res.setHeader('X-Fourth', '4')
      // Removed, then set again: last
      res.removeHeader('x-first')
      res.setHeader('X-First', 'one')
      res.end('ok')
    })
    for (let i = 0; i < 3; i++) {
      assert.deepStrictEqual(await headerLines(port), ['x-second: two', 'x-third: 3', 'x-fourth: 4', 'x-first: one'])
    }
  })

  test(`${name}: getHeader() sees what setHeader() and removeHeader() did`, async (t) => {
    const seen = []
    const port = await start(t, (req, res) => {
      seen.push(res.getHeader('x-none'))
      res.removeHeader('x-none')
      res.setHeader('X-A', 'a')
      res.setHeader('X-B', 'b')
      res.setHeader('X-C', 'c')
      seen.push(res.getHeader('x-a'), res.getHeader('X-B'), res.getHeader('x-C'))
      res.removeHeader('X-b')
      seen.push(res.getHeader('x-b'), res.getHeader('x-a'), res.getHeader('x-c'))
      res.removeHeader('x-a')
      res.removeHeader('x-c')
      seen.push(res.getHeader('x-a'), res.getHeader('x-c'))
      res.setHeader('x-c', 'again')
      seen.push(res.getHeader('X-C'))
      res.end('ok')
    })
    assert.deepStrictEqual(await headerLines(port), ['x-c: again'])
    assert.deepStrictEqual(seen, [undefined, 'a', 'b', 'c', undefined, 'a', 'c', undefined, undefined, 'again'])
  })

  test(`${name}: header values that are not strings go out as strings`, async (t) => {
    const types = []
    const port = await start(t, (req, res) => {
      res.setHeader('x-number', 42)
      res.setHeader('x-zero', 0)
      res.setHeader('x-bool', false)
      res.setHeader('x-list', ['a', 'b'])
      res.setHeader('x-empty', '')
      types.push(typeof res.getHeader('x-number'), res.getHeader('x-list'))
      res.end('ok')
    })
    assert.deepStrictEqual(await headerLines(port), [
      'x-number: 42',
      'x-zero: 0',
      'x-bool: false',
      'x-list: a,b',
      'x-empty: ',
    ])
    assert.deepStrictEqual(types, ['string', 'a,b'])
  })

  test(`${name}: a response without headers, and one with many`, async (t) => {
    const port = await start(t, (req, res) => {
      if (req.url === '/many') {
        for (let i = 0; i < 60; i++) res.setHeader(`X-Header-${i}`, `value-${i}`)
        for (let i = 0; i < 60; i += 2) res.setHeader(`x-header-${i}`, `even-${i}`)
        for (let i = 0; i < 60; i += 3) res.removeHeader(`X-HEADER-${i}`)
      }
      res.end('ok')
    })
    const expected = []
    for (let i = 0; i < 60; i++) {
      if (i % 3 !== 0) expected.push(`x-header-${i}: ${i % 2 === 0 ? 'even' : 'value'}-${i}`)
    }
    for (let i = 0; i < 2; i++) {
      assert.deepStrictEqual(await headerLines(port), [])
      assert.deepStrictEqual(await headerLines(port, '/many'), expected)
    }
  })

  test(`${name}: header values are sent as UTF-8`, async (t) => {
    const port = await start(t, (req, res) => {
      res.setHeader('x-accent', 'café')
      res.setHeader('x-wide', '日本語 €')
      res.setHeader('x-long', 'é'.repeat(200))
      res.end('ok')
    })
    const lines = (await headerLines(port)).map((line) => Buffer.from(line, 'latin1').toString())
    assert.deepStrictEqual(lines, ['x-accent: café', 'x-wide: 日本語 €', `x-long: ${'é'.repeat(200)}`])
  })

  test(`${name}: headers cannot change once the head is sent`, async (t) => {
    const errors = []
    const port = await start(t, (req, res) => {
      res.setHeader('x-before', 'yes')
      res.write('o')
      for (const change of [() => res.setHeader('x-after', 'no'), () => res.removeHeader('x-before')]) {
        try {
          change()
        } catch (err) {
          errors.push(err.message)
        }
      }
      res.end('k')
    })
    assert.deepStrictEqual(await headerLines(port), ['x-before: yes'])
    assert.strictEqual(errors.length, 2)
  })

  test(`${name}: many header names, in any case, are each lowercased to their own`, async (t) => {
    // More names than any table of them holds, some differing only in the
    // middle, asked for in two cases and in turns
    const names = []
    for (let i = 0; i < 1500; i++) names.push(`X-Name-${i.toString(36)}-Tail`, `X-${i.toString(36)}`)
    let failure
    const port = await start(t, (req, res) => {
      try {
        const from = Number(req.url.slice(1))
        for (let pass = 0; pass < 2; pass++) {
          for (let i = from; i < from + 300; i++) {
            const written = pass === 0 ? names[i] : names[i].toUpperCase()
            res.setHeader(written, `v${i}`)
            assert.strictEqual(res.getHeader(names[i].toLowerCase()), `v${i}`)
            assert.strictEqual(res.getHeader(names[i]), `v${i}`)
            res.removeHeader(pass === 0 ? names[i].toUpperCase() : names[i])
            assert.strictEqual(res.getHeader(written), undefined)
          }
        }
        res.setHeader(names[from], 'first')
        res.setHeader(names[from + 1].toUpperCase(), 'second')
      } catch (err) {
        failure = err
      }
      res.end('ok')
    })
    for (let round = 0; round < 2; round++) {
      for (let from = 0; from < names.length - 300; from += 300) {
        const lines = await headerLines(port, `/${from}`)
        if (failure) throw failure
        assert.deepStrictEqual(lines, [
          `${names[from].toLowerCase()}: first`,
          `${names[from + 1].toLowerCase()}: second`,
        ])
      }
    }
  })
}
