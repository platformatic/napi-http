/// <reference types="node" />

// Types of napi-http/compat: node:http's server API on the napi-http
// transports. The servers, requests and responses have the types of
// node:http; compat/README.md lists what differs in behaviour.

import type * as http from 'node:http'
import type * as http2 from 'node:http2'
import type { EventEmitter } from 'node:events'
import type { Transport } from '../server'

export type { Transport }

/** What a compat server takes besides the options of http.createServer() */
export interface TransportOptions {
  /**
   * The transport of this server. Default: the `NAPI_HTTP_TRANSPORT`
   * environment variable, or `'local'` where it exists.
   */
  transport?: Transport
  /** PEM private key. With `cert`, the server speaks HTTPS, like one of node:https. */
  key?: string | Buffer
  /** PEM certificate chain */
  cert?: string | Buffer
  /** With `key` and `cert`: HTTP/3 too, on the UDP port of the same number */
  http3?: boolean
}

export type ServerOptions = http.ServerOptions & TransportOptions
export type Http2ServerOptions = http2.ServerOptions & TransportOptions

/** An http.Server that says which transport it runs on */
export interface Server extends http.Server {
  readonly transport: Transport
}

/** An http2.Http2Server that says which transport it runs on */
export interface Http2Server extends http2.Http2Server {
  readonly transport: Transport
}

type Http2Listener = (request: http2.Http2ServerRequest, response: http2.Http2ServerResponse) => void

/** Like http.createServer(), on the transport of the platform or the one `options.transport` names */
export function createServer(listener?: http.RequestListener): Server
export function createServer(options: ServerOptions, listener?: http.RequestListener): Server
/** Like http.createServer(), on the thread transport */
export function createThreadServer(listener?: http.RequestListener): Server
export function createThreadServer(options: ServerOptions, listener?: http.RequestListener): Server
/** Like http.createServer(), on the local transport (not on Windows) */
export function createLocalServer(listener?: http.RequestListener): Server
export function createLocalServer(options: ServerOptions, listener?: http.RequestListener): Server

/** Like http2.createServer() (or createSecureServer(), with `key` and `cert`), with its compatibility API */
export function createHttp2Server(listener?: Http2Listener): Http2Server
export function createHttp2Server(options: Http2ServerOptions, listener?: Http2Listener): Http2Server
export function createThreadHttp2Server(listener?: Http2Listener): Http2Server
export function createThreadHttp2Server(options: Http2ServerOptions, listener?: Http2Listener): Http2Server
export function createLocalHttp2Server(listener?: Http2Listener): Http2Server
export function createLocalHttp2Server(options: Http2ServerOptions, listener?: Http2Listener): Http2Server

type ServerClass = new (listener?: http.RequestListener, options?: ServerOptions) => Server

/** The class of the servers of the thread transport */
export const CompatServer: ServerClass
/** The class of the servers of the local transport */
export const LocalCompatServer: ServerClass
/** The class of the servers of a transport (default: the one of the process) */
export function serverClass(transport?: Transport): ServerClass

export const IncomingMessage: typeof http.IncomingMessage
export const OutgoingMessage: typeof http.OutgoingMessage
export const ServerResponse: typeof http.ServerResponse
export const STATUS_CODES: typeof http.STATUS_CODES

/** What `req.socket` is: an object with the part of net.Socket that applications use, and no file descriptor */
export class FakeSocket extends EventEmitter {
  private constructor()
}
