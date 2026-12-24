// The requests made to the Next.js application (next-app/), against a server
// on plain Node.js and against the same server on the compat layer. Each
// check records what makes an answer: status, headers (but Date), and a hash
// of the decoded body. next.mjs compares the two sets.
import { createHash } from 'node:crypto'
import http from 'node:http'
import net from 'node:net'
import zlib from 'node:zlib'

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
const sha = (bytes) => createHash('sha1').update(bytes).digest('hex').slice(0, 12)

function client(port) {
  return function request(path, { method = 'GET', headers = {}, body, agent, chunked = false, abortAfter } = {}) {
    return new Promise((resolve) => {
      const started = Date.now()
      const options = { port, host: '127.0.0.1', path, method, agent }
      options.headers = { 'user-agent': 'check/1.0', 'accept-encoding': 'identity', ...headers }
      const req = http.request(options, (res) => {
        const chunks = []
        let first = null
        res.on('data', (chunk) => {
          first ??= Date.now() - started
          chunks.push(chunk)
        })
        res.on('end', () => {
          const total = Date.now() - started
          resolve({
            status: res.statusCode,
            headers: res.headers,
            body: Buffer.concat(chunks),
            chunks: chunks.length,
            first,
            total,
          })
        })
        res.on('error', (error) => resolve({ error: 'response ' + error.code }))
      })
      req.on('error', (error) => resolve({ error: 'request ' + error.code }))
      if (abortAfter) setTimeout(() => req.destroy(), abortAfter)
      if (body !== undefined && chunked) {
        req.write(body.subarray(0, body.length >> 1))
        setTimeout(() => req.end(body.subarray(body.length >> 1)), 20)
      } else req.end(body)
    })
  }
}

// What a raw socket receives for `bytes` within `wait` ms
function raw(port, bytes, wait) {
  return new Promise((resolve) => {
    const socket = net.connect(port, '127.0.0.1')
    let received = Buffer.alloc(0)
    let closed = false
    socket.on('data', (chunk) => (received = Buffer.concat([received, chunk])))
    socket.on('close', () => (closed = true))
    socket.on('error', () => {})
    socket.write(bytes)
    setTimeout(() => {
      socket.destroy()
      resolve({ received, text: received.toString('latin1'), closed })
    }, wait)
  })
}

// `next start`
export async function productionChecks(port) {
  const request = client(port)
  const results = {}

  function record(name, answer, extra = {}) {
    if (answer.error) return (results[name] = { error: answer.error })
    const headers = {}
    for (const key of Object.keys(answer.headers).sort()) if (key !== 'date') headers[key] = answer.headers[key]
    let body = answer.body
    if (answer.headers['content-encoding'] === 'gzip') body = zlib.gunzipSync(body)
    if (answer.headers['content-encoding'] === 'br') body = zlib.brotliDecompressSync(body)
    results[name] = { status: answer.status, headers, length: body.length, sha: sha(body), ...extra }
    return answer
  }
  const get = async (name, path, options) => record(name, await request(path, options))

  // App Router pages
  const home = await get('static page', '/')
  await get('static page, gzip', '/', { headers: { 'accept-encoding': 'gzip' } })
  await get('static page, HEAD', '/', { method: 'HEAD' })
  await get('dynamic page', '/dynamic?x=1&y=two', { headers: { 'x-custom': 'abc', cookie: 'session=s3cret; other=1' } })
  await get('dynamic page, HEAD', '/dynamic', { method: 'HEAD' })
  await get('dynamic page, RSC payload', '/dynamic', { headers: { rsc: '1' } })
  await get('rewrite', '/rewritten')
  {
    const answer = await request('/stream')
    const text = String(answer.body)
    record('streamed page (Suspense)', answer, {
      streamed: answer.first !== null && answer.total - answer.first > 200,
      complete: /one(<!-- -->)? after/.test(text) && text.includes('two'),
    })
  }
  await get('dynamic route', '/blog/hello')
  await get('dynamic route, gzip or br', '/blog/hello', { headers: { 'accept-encoding': 'gzip, br' } })
  await get('notFound()', '/blog/missing')
  await get('no such page', '/nope')

  // Route handlers
  await get('route handler', '/api/echo?a=1&b=2', { headers: { 'x-custom': 'zzz' } })
  const entries = Array.from({ length: 20000 }, (_, i) => ['key' + i, 'value '.repeat(6) + i])
  const json = Buffer.from(JSON.stringify(Object.fromEntries(entries)))
  await get('POST of 1 MB of JSON', '/api/echo', {
    method: 'POST',
    body: json,
    headers: { 'content-type': 'application/json', 'content-length': json.length },
  })
  const binary = Buffer.alloc(300_000, 0).map((_, i) => (i * 7) & 0xff)
  await get('chunked binary POST', '/api/echo', {
    method: 'POST',
    body: binary,
    chunked: true,
    headers: { 'content-type': 'application/octet-stream' },
  })
  await get('empty POST', '/api/echo', {
    method: 'POST',
    headers: { 'content-type': 'application/octet-stream', 'content-length': 0 },
  })
  await get('DELETE, 204', '/api/echo', { method: 'DELETE' })
  await get('method without a handler, 405', '/api/echo', { method: 'PUT' })
  {
    const answer = await request('/api/stream')
    record('streamed route handler', answer, { streamed: answer.chunks >= 3 && answer.total - answer.first > 200 })
  }
  await get('1 MiB response', '/api/big')
  await get('200 kB response, gzip', '/api/big?size=200000', { headers: { 'accept-encoding': 'gzip' } })
  await get('empty response', '/api/big?size=0')
  await get('redirect()', '/go')
  await get('proxy.js answers', '/blocked')

  // Pages Router
  await get('pages API route', '/api/legacy?x=1', { headers: { cookie: 'a=1; b=two' } })
  await get('pages API route, JSON POST', '/api/legacy', {
    method: 'POST',
    body: '{"hello":"world","n":[1,2,3]}',
    headers: { 'content-type': 'application/json' },
  })
  await get('pages API route, form POST', '/api/legacy?q=1', {
    method: 'POST',
    body: 'a=1&b=two+words',
    headers: { 'content-type': 'application/x-www-form-urlencoded' },
  })
  await get('pages API route, broken JSON', '/api/legacy', {
    method: 'POST',
    body: '{"hello":',
    headers: { 'content-type': 'application/json' },
  })
  await get('pages API route, redirect', '/api/legacy?redirect=1')
  {
    const answer = await request('/api/legacy?stream=1')
    record('pages API route, res.write() over time', answer, {
      streamed: answer.chunks >= 3 && answer.total - answer.first > 100,
    })
  }
  await get('getServerSideProps page', '/ssr?q=1')
  const buildId = /"buildId":"([^"]+)"/.exec(String((await request('/ssr')).body))?.[1]
  await get('getServerSideProps data', `/_next/data/${buildId}/ssr.json?q=1`)

  // Files
  const file = await get('public file', '/hello.txt')
  await get('public file, HEAD', '/hello.txt', { method: 'HEAD' })
  await get('public file, 304', '/hello.txt', { headers: { 'if-none-match': file.headers?.etag } })
  await get('public file, range', '/large.txt', { headers: { range: 'bytes=10-29' } })
  await get('large public file, gzip', '/large.txt', { headers: { 'accept-encoding': 'gzip' } })
  await get('large public file', '/large.txt')
  const chunk = /\/_next\/static\/[^"']+\.js/.exec(String(home.body))?.[0]
  results['static chunk linked from the page'] = { found: chunk !== undefined }
  if (chunk !== undefined) {
    const answer = await get('static chunk', chunk)
    await get('static chunk, gzip', chunk, { headers: { 'accept-encoding': 'gzip' } })
    await get('static chunk, 304', chunk, { headers: { 'if-none-match': answer.headers?.etag } })
  }
  await get('image optimizer', '/_next/image?url=%2Fpic.png&w=64&q=75', { headers: { accept: 'image/webp,*/*' } })
  await get('malformed percent-encoding', '/%E0%A4%A')

  // A server action, posted like the browser does without JavaScript
  {
    const page = await request('/actions')
    const id = /name="(\$ACTION_ID_[^"]+)"/.exec(String(page.body))?.[1]
    results['server action form'] = { found: id !== undefined }
    if (id !== undefined) {
      const boundary = '----check12345'
      const part = (name, value) =>
        `--${boundary}\r\nContent-Disposition: form-data; name="${name}"\r\n\r\n${value}\r\n`
      const body = Buffer.from(part(id, '') + part('note', 'written by the check') + `--${boundary}--\r\n`)
      const posted = await request('/actions', {
        method: 'POST',
        body,
        headers: { 'content-type': `multipart/form-data; boundary=${boundary}`, 'content-length': body.length },
      })
      results['server action POST'] = { status: posted.status ?? posted.error, location: posted.headers?.location }
      const after = await request('/actions')
      results['server action applied'] = { shown: String(after.body).includes('written by the check') }
    }
  }

  // The client leaves: the handler's request.signal fires
  {
    const count = async () => JSON.parse(String((await request('/api/abort?count=1')).body)).aborted
    const before = await count()
    const aborted = await request('/api/abort', { abortAfter: 100 })
    await sleep(900)
    results['client abort'] = { clientSaw: aborted.error, signalFired: (await count()) - before }
  }

  // One connection, kept alive
  {
    const agent = new http.Agent({ keepAlive: true, maxSockets: 1 })
    const sockets = new Set()
    agent.on('free', (socket) => sockets.add(socket))
    let ok = 0
    for (let i = 0; i < 20; i++) {
      const answer = await request(i % 2 ? '/api/echo?i=' + i : '/dynamic', { agent })
      if (answer.status === 200) ok++
    }
    results['20 requests on one connection'] = { ok, sockets: sockets.size }
    agent.destroy()
  }

  // Many at once
  {
    const agent = new http.Agent({ keepAlive: true, maxSockets: 40 })
    const paths = (i) => ['/dynamic?i=' + i, '/api/echo?i=' + i, '/blog/p' + i, '/hello.txt'][i % 4]
    const all = await Promise.all(Array.from({ length: 300 }, (_, i) => request(paths(i), { agent })))
    const bad = all.filter((answer) => answer.status !== 200)
    results['300 requests, 40 connections'] = {
      ok: all.length - bad.length,
      bad: bad.slice(0, 3).map((answer) => answer.status ?? answer.error),
    }
    agent.destroy()
  }

  // Two pipelined requests
  {
    const head = (path) => `GET ${path} HTTP/1.1\r\nHost: localhost\r\n\r\n`
    const { text } = await raw(port, head('/api/echo?p=1') + head('/hello.txt'), 500)
    results['pipelined pair'] = {
      responses: (text.match(/HTTP\/1\.1 200/g) ?? []).length,
      hasFile: text.includes('hello from public'),
    }
  }

  // HTTP/1.0 without keep-alive: the server closes
  {
    const { text, closed } = await raw(port, 'GET /hello.txt HTTP/1.0\r\n\r\n', 400)
    results['HTTP/1.0 request'] = { statusLine: text.slice(0, 12), closed, hasFile: text.includes('hello from public') }
  }

  return results
}

// `next dev`: pages compile and answer, and the hot-reload WebSocket opens
export async function devChecks(port) {
  const request = client(port)
  const results = {}
  for (const path of ['/', '/dynamic', '/api/echo?a=1', '/api/legacy']) {
    const answer = await request(path)
    results[`GET ${path}`] = { status: answer.status ?? answer.error, hasBody: (answer.body?.length ?? 0) > 0 }
  }
  // The WebSocket of hot reload (Turbopack's path; a path Next.js does not
  // know gets no answer at all on plain Node.js, which is no reference)
  {
    const path = '/_next/hmr'
    const lines = [`GET ${path} HTTP/1.1`, `Host: localhost:${port}`, 'Upgrade: websocket', 'Connection: Upgrade']
    lines.push(
      'Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==',
      'Sec-WebSocket-Version: 13',
      `Origin: http://localhost:${port}`,
    )
    const { text } = await raw(port, lines.join('\r\n') + '\r\n\r\n', 1500)
    results[`WebSocket upgrade ${path}`] = {
      statusLine: text.slice(0, Math.max(0, text.indexOf('\r\n'))) || 'nothing',
      // The answer to the key above, from RFC 6455
      accepted: /sec-websocket-accept: s3pPLMBiTxaQ9kYGzzhZRbK\+xOo=/i.test(text),
    }
  }
  return results
}
