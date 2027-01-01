# Platforms, protocols and environment

## Platforms

The package installs a prebuilt binary for:

| Platform             | Architecture | Package                                    | Transports              | Build          |
| -------------------- | ------------ | ------------------------------------------ | ----------------------- | -------------- |
| Linux, glibc         | x64          | `@platformatic/napi-http-linux-x64-gnu`    | local (default), thread | profile-guided |
| Linux, glibc         | arm64        | `@platformatic/napi-http-linux-arm64-gnu`  | local (default), thread | profile-guided |
| Linux, musl (Alpine) | x64          | `@platformatic/napi-http-linux-x64-musl`   | local (default), thread | plain          |
| Linux, musl (Alpine) | arm64        | `@platformatic/napi-http-linux-arm64-musl` | local (default), thread | plain          |
| macOS                | arm64        | `@platformatic/napi-http-darwin-arm64`     | local (default), thread | profile-guided |
| macOS                | x64          | `@platformatic/napi-http-darwin-x64`       | local (default), thread | plain          |
| Windows              | x64          | `@platformatic/napi-http-win32-x64-msvc`   | thread                  | profile-guided |
| Windows              | arm64        | `@platformatic/napi-http-win32-arm64-msvc` | thread                  | plain          |

npm installs the package of the platform as an optional dependency of
`napi-http`. The Linux glibc binaries need glibc 2.17 or later.

On another platform, [build it from source](../how-to/build-from-source.md).

Node.js 22 or later (`engines` in `package.json`). 22, 24 and 26 are tested
in CI, on every platform of the table.

## Protocols

| Protocol           | When                                                                                      |
| ------------------ | ----------------------------------------------------------------------------------------- |
| HTTP/1.1           | Always. Keep-alive and pipelining                                                         |
| HTTP/2 over TLS    | With `key` and `cert`, for the clients that offer it (ALPN)                               |
| HTTP/2 without TLS | For the clients that start with it directly (prior knowledge). There is no `Upgrade: h2c` |
| HTTP/3             | With `key`, `cert` and `http3: true`, on the UDP port of the same number                  |

`req.httpVersion` is `'1.0'`, `'1.1'`, `'2.0'` or `'3.0'`.

HTTP/2 is what the plain server speaks unless it is told not to
(`http2: false`), and what `createHttp2Server()` of `napi-http/compat`
speaks. `createServer()` of `napi-http/compat` speaks HTTP/1.1 only, like
`http.createServer()` and `https.createServer()` of Node.js: it does not
offer HTTP/2 over TLS, and it closes a connection that starts with HTTP/2.

TLS is [rustls](https://github.com/rustls/rustls) with aws-lc-rs: TLS 1.2
and 1.3, including the post-quantum key exchange X25519MLKEM768.

What HTTP/3 does not do: the trailers of a request are not read, and there
is no 0-RTT, server push, WebTransport or extended `CONNECT`.

## Entry points

| Module                      | What it is                                       | Reference                                          |
| --------------------------- | ------------------------------------------------ | -------------------------------------------------- |
| `napi-http`                 | The plain server                                 | [The server API](./server.md)                      |
| `napi-http/compat`          | The `node:http` and `node:http2` server API      | [The compatibility layer](./compat.md)             |
| `napi-http/compat/register` | The preload that serves an unchanged application | [The compatibility layer](./compat.md#the-preload) |
| `napi-http/agent.js`        | An HTTP/1.1 client, a dispatcher of undici       | [The HTTP client (`Agent`)](./agent.md)            |
| `napi-http/http3.js`        | A small HTTP/3 client                            | [The HTTP/3 client](./http3-client.md)             |

## Environment variables

| Variable                      | Values            | Effect                                                                                                                                     |
| ----------------------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| `NAPI_HTTP_TRANSPORT`         | `local`, `thread` | The transport of the servers that do not name one in their options. Another value makes `createServer()` throw; so does `local` on Windows |
| `NAPI_HTTP_COMPAT_CLASSES`    | `0`               | The preload leaves the classes of `node:http` as they are (see [The compatibility layer](./compat.md#environment-variables))               |
| `NAPI_RS_NATIVE_LIBRARY_PATH` | a path            | Loads the native addon from that file, in place of the one of the platform's package. For development                                      |
