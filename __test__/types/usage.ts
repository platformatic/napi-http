// Checked by __test__/types.spec.ts with tsc, never run: what an
// application in TypeScript writes against the package's types, and what
// those must refuse (@ts-expect-error fails the check where nothing is
// wrong).
import { createServer, createThreadServer, createLocalServer, Server, Request, Response } from 'napi-http'
import type { ServerOptions, Transport, AddressInfo } from 'napi-http'
import * as compat from 'napi-http/compat'
import { connect } from 'napi-http/http3.js'
import { Agent } from 'napi-http/agent.js'
import { request, setGlobalDispatcher } from 'undici'
import type { Dispatcher } from 'undici'
import type { IncomingMessage, ServerResponse } from 'node:http'
import { Readable } from 'node:stream'

async function plain() {
  const server = createServer((req, res) => {
    const method: string = req.method
    const host: string | undefined = req.headers.host
    const raw: string[] = req.rawHeaders
    req.on('data', (chunk) => {
      const length: number = chunk.length
      void length
    })
    req.on('end', () => {})
    req.once('aborted', () => {})
    res.statusCode = 201
    res.setHeader('content-length', 2)
    res.setHeader('content-type', 'text/plain')
    const type: string | undefined = res.getHeader('content-type')
    res.removeHeader('x-none')
    const more: boolean = res.write(Buffer.from('o'))
    if (!more) res.once('drain', () => res.end('k'))
    else res.end(new Uint8Array([107]))
    void [method, host, raw, type, req.url, req.httpVersion]
    // @ts-expect-error a request is no stream
    req.pipe(process.stdout)
    // @ts-expect-error not a header value
    res.setHeader('x', { a: 1 })
  })
  const transport: Transport = server.transport
  const listening: Server = await server.listen(0, '127.0.0.1')
  await server.listen()
  await server.listen(0, () => {})
  await server.listen('3000', '127.0.0.1', () => {})
  await server.listen(() => {})
  await server.listen(process.env.PORT)
  const address: AddressInfo | null = server.address()
  server.on('request', (req: Request, res: Response) => res.end())
  await server.close()
  void [transport, listening, address, server.getStats(), server.getStatsSummary()]

  const options: ServerOptions = {
    transport: 'thread',
    maxBodyBytes: 1024,
    requestTimeoutMs: 0,
    key: 'pem',
    cert: Buffer.from('pem'),
    http3: true,
  }
  createThreadServer(() => {}, options)
  createLocalServer(() => {})
  // One port for the servers of several worker threads (Linux)
  createServer(() => {}, { reusePort: true })
  // @ts-expect-error true or false
  createServer(() => {}, { reusePort: 2 })
  new Server((req, res) => res.end(req.url))

  // @ts-expect-error no such transport
  createServer(() => {}, { transport: 'carrier-pigeon' })
  // @ts-expect-error a handler is needed
  createServer()
  // @ts-expect-error the options come second (they come first on napi-http/compat)
  createServer({}, () => {})
  // @ts-expect-error requests are made by the server
  new Request()
}

function nodeCompat() {
  const server = compat.createServer((req, res) => {
    const request: IncomingMessage = req
    const response: ServerResponse = res
    req.pipe(res)
    void [request, response]
  })
  server.listen(0, () => {})
  server.keepAliveTimeout = 1000
  const transport: Transport = server.transport
  void transport
  compat.createServer({ transport: 'thread', keepAliveTimeout: 5 }, (req, res) => res.end())
  compat.createThreadServer({ key: 'pem', cert: 'pem' })
  compat.createLocalServer()
  const h2 = compat.createHttp2Server((request, response) => response.end(request.httpVersion))
  h2.on('session', (session) => session.close())
  const sameTransport: Transport = h2.transport
  void sameTransport
  const ServerClass = compat.serverClass('thread')
  new ServerClass((req, res) => res.end())
  const message: typeof IncomingMessage = compat.IncomingMessage
  void [message, compat.STATUS_CODES[404]]
  // @ts-expect-error no such transport
  compat.createServer({ transport: 'carrier-pigeon' })
}

async function http3() {
  const session = await connect({
    host: 'localhost',
    port: 3000,
    ca: [Buffer.from('pem'), 'pem'],
    headersTimeout: 5000,
    bodyTimeout: 5000,
    maxResponseSize: 1024 * 1024,
  })
  const { status, headers, rawHeaders, body } = await session.request({
    method: 'POST',
    path: '/',
    headers: { 'x-one': 'a', 'x-many': ['a', 'b'], 'content-length': 2 },
    body: 'hi',
  })
  const code: number = status
  const cookies: string | string[] | undefined = headers['set-cookie']
  const bytes: Buffer = await body.bytes()
  const text: string = await body.text()
  const json: unknown = await body.json()
  for await (const chunk of body) void (chunk as Buffer).length
  body.destroy()
  // @ts-expect-error the body is a stream, not its bytes
  const whole: Buffer = body
  void [code, cookies, bytes, text, json, whole, rawHeaders]
  await session.request()
  await session.request({ headersTimeout: 0, bodyTimeout: 0, maxResponseSize: 0 })
  // A request body that is a stream
  await session.request({ method: 'PUT', body: Readable.from(['a', Buffer.from('b')]) })
  await session.request({
    method: 'PUT',
    body: (async function* () {
      yield 'a'
      yield new Uint8Array(1)
    })(),
  })
  // @ts-expect-error a timeout is a number
  await session.request({ headersTimeout: '1s' })
  // @ts-expect-error there is no timeout of the whole request
  await session.request({ timeout: 1000 })
  await session.close()
  // @ts-expect-error a path is a string
  await session.request({ path: 1 })
}

async function client() {
  const agent = new Agent({
    connections: 16,
    keepAliveTimeout: 4000,
    headersTimeout: 30_000,
    bodyTimeout: 30_000,
    connect: { timeout: 5000, ca: 'pem', rejectUnauthorized: true, servername: 'example.com' },
  })
  // It is a dispatcher of undici: whatever takes one takes it
  const dispatcher: Dispatcher = agent
  const { statusCode, body } = await request('http://localhost:3000/', { dispatcher })
  const text: string = await body.text()
  setGlobalDispatcher(agent)
  void [statusCode, text]
  await agent.close()
  // @ts-expect-error a custom connector is not supported
  new Agent({ connect: () => {} })
  // @ts-expect-error no such option
  new Agent({ pipelining: 2 })
}

void [plain, nodeCompat, http3, client]
