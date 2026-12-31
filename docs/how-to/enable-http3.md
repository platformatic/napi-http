# How to enable HTTP/3

This guide shows how to make an HTTPS server answer over HTTP/3 as well. It
assumes a server that already has a key and a certificate (see
[How to serve HTTPS and HTTP/2](./serve-https.md)).

## Steps

1. Add `http3: true` to the options:

   ```js
   const server = createServer(handler, { key, cert, http3: true })
   await server.listen(443, '0.0.0.0')
   ```

   The server now also listens on the UDP port of the same number as its
   TCP port.

2. Let UDP traffic to that port through your firewall and your load
   balancer. HTTP/3 runs over QUIC, which is UDP: a rule that only allows
   TCP 443 leaves every client on HTTP/1.1 and HTTP/2, silently.

3. Check that clients are told about it. The HTTP/1.1 and HTTP/2 responses
   of the server carry an `Alt-Svc` header, which is how browsers find
   HTTP/3:

   ```bash
   curl -sI https://your.host/ | grep -i alt-svc
   # alt-svc: h3=":443"; ma=86400
   ```

4. Check HTTP/3 itself, with a `curl` that was built with it:

   ```bash
   curl --http3 https://your.host/
   ```

   or with the client that comes with the package:

   ```js
   const { connect } = require('napi-http/http3.js')

   const session = await connect({ host: 'your.host', port: 443 })
   const { status, body } = await session.request({ path: '/' })
   console.log(status, await body.text())
   await session.close()
   ```

Handlers do not change: `req.httpVersion` is `'3.0'` for a request that came
over HTTP/3.

## Variations

- **Your own `Alt-Svc`.** A handler that sets the `Alt-Svc` header itself
  keeps its value: the server does not add its own.
- **A public port that differs from the one you listen on** (a container
  that maps 443 to 8443): the header names the port the server listens on,
  so set `Alt-Svc` yourself with the public one.
- **The compatibility layer** takes the same option:
  `createServer({ key, cert, http3: true }, handler)` of `napi-http/compat`.

## Related

- [The HTTP/3 client](../reference/http3-client.md).
- [What HTTP/3 does not do here](../reference/platforms.md#protocols).
