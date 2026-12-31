#!/usr/bin/env node
// HTTP/3 next to HTTP/2 on one napi-http server (hello world), and HTTP/2
// on node:http2 for reference. Node.js has no HTTP/3 server to compare with.
//
//   node benchmarks/http3.mjs [--connections 8] [--streams 32] [--seconds 5]
//
// The HTTP/3 client is the addon's own (http3.js) and the HTTP/2 client is
// node:http2; both run in this process, the server in another. So the
// numbers say how the protocols compare through these clients, not what
// the server could do against a faster one. Pin the two processes apart
// with SERVER_CPUS and CLIENT_CPUS (taskset lists) for steadier numbers.
import { spawn, spawnSync } from 'node:child_process'
import { readFileSync } from 'node:fs'
import http2 from 'node:http2'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

const require = createRequire(import.meta.url)
const here = dirname(fileURLToPath(import.meta.url))
const fixtures = join(here, '..', '__test__', 'fixtures')
const ca = readFileSync(join(fixtures, 'ca-cert.pem'), 'utf8')

const args = process.argv.slice(2)
const option = (name, fallback) => {
  const at = args.indexOf(`--${name}`)
  return at === -1 ? fallback : Number(args[at + 1])
}
const connections = option('connections', 8)
const streams = option('streams', 32)
const seconds = option('seconds', 5)

// The server side: `node benchmarks/http3.mjs --serve napi|node`
if (args[0] === '--serve') {
  const key = readFileSync(join(fixtures, 'leaf-key.pem'), 'utf8')
  const cert = readFileSync(join(fixtures, 'leaf-cert.pem'), 'utf8')
  const handler = (req, res) => {
    res.setHeader('Content-Type', 'text/plain')
    res.end('Hello World')
  }
  if (args[1] === 'napi') {
    // On the transport of the platform, or the one NAPI_HTTP_TRANSPORT names
    const { createServer } = require('../server.js')
    const server = createServer(handler, { key, cert, http3: true })
    await server.listen(0, '127.0.0.1')
    console.log(`port ${server.address().port}`)
  } else {
    const server = http2.createSecureServer({ key, cert }, handler)
    server.listen(0, '127.0.0.1', () => console.log(`port ${server.address().port}`))
  }
} else {
  if (process.env.CLIENT_CPUS) {
    spawnSync('taskset', ['-cp', process.env.CLIENT_CPUS, String(process.pid)], { stdio: 'ignore' })
  }
  const rows = []
  for (const [name, kind, protocol] of [
    ['napi-http, HTTP/3', 'napi', 'h3'],
    ['napi-http, HTTP/2', 'napi', 'h2'],
    ['node:http2, HTTP/2', 'node', 'h2'],
  ]) {
    const server = await serve(kind)
    try {
      await run(protocol, server.port, 1) // warm up
      rows.push({ name, ...(await run(protocol, server.port, seconds)) })
    } finally {
      server.stop()
    }
  }
  console.log(`\n${connections} connections, ${streams} requests at a time on each, ${seconds} s\n`)
  console.log('| Server and protocol | Requests/s | Mean latency |')
  console.log('| --- | --- | --- |')
  for (const row of rows) {
    console.log(`| ${row.name} | ${Math.round(row.rate).toLocaleString('en')} | ${row.latency.toFixed(2)} ms |`)
  }
  process.exit(0)
}

function serve(kind) {
  const command = process.env.SERVER_CPUS ? 'taskset' : process.execPath
  const prefix = process.env.SERVER_CPUS ? ['-c', process.env.SERVER_CPUS, process.execPath] : []
  const child = spawn(command, [...prefix, fileURLToPath(import.meta.url), '--serve', kind], {
    stdio: ['ignore', 'pipe', 'inherit'],
  })
  return new Promise((resolve, reject) => {
    child.stdout.setEncoding('utf8').on('data', (text) => {
      const match = /port (\d+)/.exec(text)
      if (match) resolve({ port: Number(match[1]), stop: () => child.kill('SIGKILL') })
    })
    child.on('exit', (code) => reject(new Error(`the ${kind} server exited with ${code}`)))
  })
}

// `streams` requests in flight on each of `connections` connections, each
// replaced as soon as it is answered, for `duration` seconds
async function run(protocol, port, duration) {
  const clients = await Promise.all(Array.from({ length: connections }, () => client(protocol, port)))
  const deadline = Date.now() + duration * 1000
  let done = 0
  let waited = 0
  const started = performance.now()
  await Promise.all(
    clients.flatMap((one) =>
      Array.from({ length: streams }, async () => {
        while (Date.now() < deadline) {
          const sent = performance.now()
          const body = await one.get()
          if (body.length !== 11) throw new Error(`unexpected answer: ${body}`)
          waited += performance.now() - sent
          done++
        }
      }),
    ),
  )
  const elapsed = (performance.now() - started) / 1000
  await Promise.all(clients.map((one) => one.close()))
  return { rate: done / elapsed, latency: waited / done }
}

async function client(protocol, port) {
  if (protocol === 'h3') {
    const { connect } = require('../http3.js')
    const session = await connect({ host: '127.0.0.1', port, servername: 'localhost', ca })
    return {
      get: async () => (await session.request({ path: '/' })).body.bytes(),
      close: () => session.close(),
    }
  }
  const session = http2.connect(`https://localhost:${port}`, { ca })
  await new Promise((resolve, reject) => session.once('connect', resolve).once('error', reject))
  return {
    get: () =>
      new Promise((resolve, reject) => {
        const req = session.request({ ':path': '/' })
        const chunks = []
        req.on('data', (chunk) => chunks.push(chunk))
        req.on('end', () => resolve(Buffer.concat(chunks)))
        req.on('error', reject)
        req.end()
      }),
    close: () => new Promise((resolve) => session.close(resolve)),
  }
}
