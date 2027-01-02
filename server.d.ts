/// <reference types="node" />

// Types of the package's entry (server.js): createServer() and what it
// gives a handler. Written by hand: lib/index.d.ts, which napi-rs generates,
// describes the native binding only.

import { EventEmitter } from 'node:events'

/**
 * Where a server runs.
 *
 * - `'local'`: on the JavaScript thread's own event loop. The default on
 *   Linux and macOS; it does not exist on Windows.
 * - `'thread'`: on threads of its own. The default on Windows.
 */
export type Transport = 'local' | 'thread'

export interface ServerOptions {
  /**
   * The transport of this server. Default: the `NAPI_HTTP_TRANSPORT`
   * environment variable, or `'local'` where it exists.
   */
  transport?: Transport
  /** PEM private key. With `cert`, the server speaks HTTPS (and HTTP/2 over ALPN). */
  key?: string | Buffer
  /** PEM certificate chain */
  cert?: string | Buffer
  /** With `key` and `cert`: HTTP/3 too, on the UDP port of the same number. Default: false. */
  http3?: boolean
  /**
   * `false`: HTTP/1.1 only. HTTP/2 is not offered over TLS, and a connection
   * that starts with it is closed. Default: HTTP/2 is spoken.
   */
  http2?: false
  /**
   * Milliseconds a handler has to start its response: 503 and the connection
   * closes after that. 0 disables it. Default: 60000.
   */
  requestTimeoutMs?: number
  /**
   * Milliseconds a request head has to arrive, which is also how long an
   * idle keep-alive connection stays, how long a TLS handshake may take,
   * and how long an HTTP/2 connection stays without a request. 0 disables
   * it. Default: 60000.
   */
  headersTimeoutMs?: number
  /** The most bytes of a request head: 431 over it. Default: 16384 (the thread transport takes no less than 8192). */
  maxHeaderSize?: number
  /** The most bytes of a request body: 413 over it, and the connection closes. 0: no limit (the default). */
  maxBodyBytes?: number
  /**
   * Share the port with the other servers that listen on it with
   * `reusePort` too (`SO_REUSEPORT`), in this thread, in a worker thread or
   * in another process of the same user: the system gives each new
   * connection to one of them. Linux only, and not with `http3`:
   * `listen()` rejects otherwise. Default: false.
   */
  reusePort?: boolean
  /** Thread transport: independent stream pairs between Rust and JavaScript. Default: 1. */
  shards?: number
  /** Collects batching statistics for `getStats()` and `getStatsSummary()`. Default: false. */
  collectStats?: boolean

  // Batching thresholds of the thread transport (see DEFAULT_OPTIONS in lib/batched.js)
  requestHeadersBufferSize?: number
  requestHeadersBatchMinBytes?: number
  requestHeadersBatchMaxWaitUs?: number
  requestBodiesBufferSize?: number
  requestBodiesBatchMinBytes?: number
  requestBodiesBatchMaxWaitUs?: number
  responseHeadersBufferSize?: number
  responseHeadersBatchMinBytes?: number
  responseHeadersBatchMaxWaitUs?: number
  responseBodiesBufferSize?: number
  responseBodiesBatchMinBytes?: number
  responseBodiesBatchMaxWaitUs?: number
  /** Accepted and unused */
  bodyBufferSize?: number
}

/** Where a server listens */
export interface AddressInfo {
  address: string
  /** `'IPv4'` or `'IPv6'` */
  family: string
  port: number
}

/**
 * A request, as a handler gets it: the common part of node:http's
 * IncomingMessage. It is an EventEmitter and not a stream: the body comes
 * in `'data'` events as it arrives, then `'end'`.
 */
export class Request extends EventEmitter {
  private constructor()
  method: string
  url: string
  /** `'1.0'`, `'1.1'`, `'2.0'` or `'3.0'` */
  httpVersion: string
  /**
   * Names in lower case. A header sent more than once is what node:http
   * makes of it: the first value of the headers that have one value
   * (`host`, `authorization`, `content-type`, `content-length`,
   * `user-agent`, `referer` and the others of node:http's list), the values
   * of `cookie` joined with `'; '`, and the values of any other joined with
   * `', '`. `set-cookie` is joined too: every value is a string. See
   * `rawHeaders` for each header as it came.
   */
  readonly headers: Record<string, string>
  /** `[name, value, name, value, ...]`, as sent */
  rawHeaders: string[]

  on(event: 'data', listener: (chunk: Buffer) => void): this
  /** `'aborted'`: the client went away before the response was complete; `'close'` follows it */
  on(event: 'end' | 'aborted' | 'close', listener: () => void): this
  on(event: string | symbol, listener: (...args: any[]) => void): this
  once(event: 'data', listener: (chunk: Buffer) => void): this
  once(event: 'end' | 'aborted' | 'close', listener: () => void): this
  once(event: string | symbol, listener: (...args: any[]) => void): this
}

/** A response: the common part of node:http's ServerResponse */
export class Response extends EventEmitter {
  private constructor()
  /** An integer from 100 to 999. Default: 200. Setting it after the head was sent throws. */
  statusCode: number
  readonly writableHighWaterMark: number
  /** Bytes written that the transport has no room for yet */
  readonly writableLength: number
  /** `write()` returned false and `'drain'` has not come yet */
  readonly writableNeedDrain: boolean

  /**
   * Throws once the head was sent, and for what cannot be sent, with the
   * codes of node:http: a name that is no token (`ERR_INVALID_HTTP_TOKEN`),
   * a value that is `undefined` (`ERR_HTTP_INVALID_HEADER_VALUE`) or has a
   * control character other than a tab, such as a line break
   * (`ERR_INVALID_CHAR`). A value is sent as UTF-8. A name over 65,535
   * bytes and the 16,385th header throw a RangeError (`ERR_OUT_OF_RANGE`).
   */
  setHeader(name: string, value: string | number): void
  /** The value set for `name`, whatever its case */
  getHeader(name: string): string | undefined
  /** Throws once the head was sent */
  removeHeader(name: string): void
  /**
   * Sends a part of the body (and the head, with the first one). False when
   * the client is not keeping up: `'drain'` says when to go on.
   */
  write(chunk: string | Uint8Array): boolean
  /** Ends the response, with `data` as the last (or only) part of its body */
  end(data?: string | Uint8Array | null): void

  /** `'close'`: the client went away before the response was complete */
  on(event: 'drain' | 'finish' | 'close', listener: () => void): this
  on(event: string | symbol, listener: (...args: any[]) => void): this
  once(event: 'drain' | 'finish' | 'close', listener: () => void): this
  once(event: string | symbol, listener: (...args: any[]) => void): this
}

export type RequestListener = (req: Request, res: Response) => void

export class Server extends EventEmitter {
  constructor(handler: RequestListener, options?: ServerOptions)
  /** The transport this server runs on */
  readonly transport: Transport
  /**
   * Starts listening; the port is bound when this returns. Port 0 (the
   * default) lets the system pick one: see `address()`. A port may be a
   * string of digits. A callback is a listener of `'listening'`, for this
   * once; unlike `node:http`, `listen()` returns a promise of the server.
   */
  listen(port?: number | string, host?: string, callback?: () => void): Promise<this>
  listen(port: number | string, callback: () => void): Promise<this>
  listen(callback: () => void): Promise<this>
  /** Where the server listens; null before `listen()` */
  address(): AddressInfo | null
  /** Stops listening and resolves once the requests in flight are answered */
  close(): Promise<void>
  /** Batching statistics, or null without `collectStats` */
  getStats(): Record<string, unknown> | null
  getStatsSummary(): string
  resetStats(): void

  on(event: 'request', listener: RequestListener): this
  on(event: 'listening' | 'close', listener: () => void): this
  on(event: string | symbol, listener: (...args: any[]) => void): this
  once(event: 'request', listener: RequestListener): this
  once(event: 'listening' | 'close', listener: () => void): this
  once(event: string | symbol, listener: (...args: any[]) => void): this
}

/** A server on the transport of the platform, or the one `options.transport` names */
export function createServer(handler: RequestListener, options?: ServerOptions): Server
/** A server on the thread transport */
export function createThreadServer(handler: RequestListener, options?: ServerOptions): Server
/** A server on the local transport. Throws on Windows, where it does not exist. */
export function createLocalServer(handler: RequestListener, options?: ServerOptions): Server
