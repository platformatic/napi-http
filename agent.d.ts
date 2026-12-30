/// <reference types="node" />

// Types of the HTTP client (agent.js): a dispatcher of undici

import { Dispatcher } from 'undici'

/** How the agent connects. It is an object: a connector function, as undici takes, is not supported. */
export interface AgentConnectOptions {
  /** Milliseconds a connection may take to open, TLS handshake included. Default: 10000. 0: no limit. */
  timeout?: number
  /** Connect to this unix socket, whatever the origin's host and port */
  socketPath?: string
  /** TLS server name, when it is not the origin's host */
  servername?: string
  /** PEM certificates to trust, in place of the root certificates of Node.js */
  ca?: string | Buffer | Array<string | Buffer>
  /** PEM client certificate chain, with `key` */
  cert?: string | Buffer | Array<string | Buffer>
  /** PEM private key of `cert` */
  key?: string | Buffer | Array<string | Buffer>
  /** false: any certificate is accepted. Default: true. */
  rejectUnauthorized?: boolean
}

export interface AgentOptions {
  /** Connections to one origin at most. Default: 0, no limit. */
  connections?: number
  /** Milliseconds a connection stays open with no request. Default: 4000. */
  keepAliveTimeout?: number
  /** The most a server's `Keep-Alive: timeout=` may ask for, in milliseconds. Default: 600000. */
  keepAliveMaxTimeout?: number
  /** Milliseconds taken off a server's `Keep-Alive: timeout=`, to stop before the server does. Default: 2000. */
  keepAliveTimeoutThreshold?: number
  /** Milliseconds to wait for the head of a response. Default: 300000. 0: no limit. */
  headersTimeout?: number
  /** Milliseconds between two pieces of a response body. Default: 300000. 0: no limit. */
  bodyTimeout?: number
  /** The same as `connect.timeout` */
  connectTimeout?: number
  /** The same as `connect.socketPath` */
  socketPath?: string
  connect?: AgentConnectOptions
}

/**
 * An HTTP/1.1 client with the interface of undici's `Agent`: pass it as
 * `dispatcher` to `request()`, `stream()`, `pipeline()` and `fetch()`, or to
 * `setGlobalDispatcher()`. Unix only, and undici is to be installed.
 */
export class Agent extends Dispatcher {
  constructor(options?: AgentOptions)
}
