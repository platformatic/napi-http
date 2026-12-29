/// <reference types="node" />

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
}

export interface RequestOptions {
  /** Default: `'GET'` */
  method?: string
  /** Default: `'/'` */
  path?: string
  /** A header to send more than once takes an array */
  headers?: Record<string, string | number | ReadonlyArray<string | number>>
  body?: string | Uint8Array | null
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
  /** The whole body */
  body: Buffer
}

/** One QUIC connection; its requests run at the same time */
export class Http3Session {
  private constructor()
  /** Sends a request and resolves with the whole response */
  request(options?: RequestOptions): Promise<Http3Response>
  /** Closes the connection. Requests in flight fail. */
  close(): Promise<void>
}

export function connect(options?: ConnectOptions): Promise<Http3Session>
