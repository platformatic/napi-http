/// <reference types="node" />

import type { Readable } from 'node:stream'

// Types of the small HTTP/3 client (http3.js)

export interface ConnectOptions {
  /** Default: `'localhost'` */
  host?: string
  /** Default: 443 */
  port?: number
  /** TLS server name, when it is not the host */
  servername?: string
  /** PEM certificates to trust, in place of the root certificates of Node.js */
  ca?: string | Buffer | Array<string | Buffer>
  /** false: any certificate is accepted */
  rejectUnauthorized?: boolean
  /** Milliseconds the connection may take to open. Default: 10000. */
  timeout?: number
  /**
   * Milliseconds the server may take to start its response, once the
   * request was sent. 0: no limit. Default: 30000.
   */
  headersTimeout?: number
  /**
   * Milliseconds the server may take to send more of a body that is being
   * read, or to take more of a request body that is being sent. 0: no
   * limit. Default: 30000.
   */
  bodyTimeout?: number
  /**
   * The most bytes of a response body: a larger one fails. 0: no limit.
   * Default: no limit for a body read as a stream, 64 MiB for one read
   * whole (`text()`, `json()`, `bytes()`).
   */
  maxResponseSize?: number
}

export interface RequestOptions {
  /** Default: `'GET'` */
  method?: string
  /** Default: `'/'` */
  path?: string
  /** A header to send more than once takes an array */
  headers?: Record<string, string | number | ReadonlyArray<string | number>>
  /**
   * A string or bytes, or a stream of them (a `Readable`, an async
   * generator), which is read as fast as the server takes it, and closed
   * when the request fails or the response is over before it
   */
  body?: string | Uint8Array | AsyncIterable<string | Uint8Array> | null
  /** Milliseconds the server may take to start its response. 0: no limit. Default: the session's `headersTimeout`. */
  headersTimeout?: number
  /**
   * Milliseconds the server may take to send more of the body, or to take
   * more of the request body. 0: no limit. Default: the session's
   * `bodyTimeout`.
   */
  bodyTimeout?: number
  /**
   * The most bytes of the response body. 0: no limit. Default: the
   * session's `maxResponseSize`.
   */
  maxResponseSize?: number
}

/**
 * The body of a response: a stream of `Buffer`s. The server sends no more
 * than is read. Read it to its end or destroy it: until then the request
 * is open.
 *
 * `text()`, `json()` and `bytes()` hold the whole body in memory: up to
 * `maxResponseSize`, and up to 64 MiB when no `maxResponseSize` was given.
 * They reject for a larger one.
 */
export class Http3Body extends Readable {
  private constructor()
  /** Reads the whole body into memory, as UTF-8 */
  text(): Promise<string>
  /** Reads the whole body into memory, and parses it as JSON */
  json(): Promise<unknown>
  /** Reads the whole body into memory */
  bytes(): Promise<Buffer>
}

export interface Http3Response {
  status: number
  /**
   * Names in lower case. A header sent more than once is joined with
   * `', '`, but for `set-cookie`, which is an array.
   */
  headers: Record<string, string | string[]>
  /** `[name, value, name, value, ...]` */
  rawHeaders: string[]
  body: Http3Body
}

/** One QUIC connection; its requests run at the same time */
export class Http3Session {
  private constructor()
  /**
   * Sends a request and resolves with its response as soon as the head is
   * there. Rejects when the head does not come within `headersTimeout`,
   * when the server takes none of the request body for `bodyTimeout`, or
   * when the head announces a body larger than `maxResponseSize`: the
   * connection goes on.
   */
  request(options?: RequestOptions): Promise<Http3Response>
  /** Closes the connection. Requests in flight fail. */
  close(): Promise<void>
}

export function connect(options?: ConnectOptions): Promise<Http3Session>
