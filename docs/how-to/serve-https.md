# How to serve HTTPS and HTTP/2

This guide shows how to give a server a certificate, so that it speaks HTTPS
and, with the clients that offer it, HTTP/2. It assumes a working server
and a private key and certificate in PEM format.

## Steps

1. Read the key and the certificate chain, and pass them as options:

   ```js
   const { readFileSync } = require('node:fs')
   const { createServer } = require('napi-http')

   const server = createServer(
     (req, res) => {
       res.setHeader('Content-Type', 'text/plain')
       res.end(`Hello over HTTP/${req.httpVersion}\n`)
     },
     { key: readFileSync('key.pem'), cert: readFileSync('cert.pem') },
   )

   await server.listen(443, '0.0.0.0')
   ```

   `key` and `cert` are strings or Buffers. `cert` holds the server's
   certificate first, then the intermediate ones.

2. Check both protocols:

   ```bash
   curl https://your.host/              # Hello over HTTP/2.0
   curl --http1.1 https://your.host/    # Hello over HTTP/1.1
   ```

The protocol is negotiated per connection (ALPN): a handler does not change,
and `req.httpVersion` tells which one a request came over.

## With the `node:http` compatibility layer

An application that calls `https.createServer({ key, cert }, handler)` gets
HTTPS under the preload (`node -r napi-http/compat/register app.js`), over
HTTP/1.1 only, as on Node.js. One that calls
`http2.createSecureServer({ key, cert }, handler)` gets HTTP/2 too.
Without the preload, `createServer({ key, cert }, handler)` and
`createHttp2Server({ key, cert }, handler)` of `napi-http/compat` take the
options first, as `node:https` and `node:http2` do.

## For local development

A self-signed certificate for `localhost`:

```bash
openssl req -x509 -newkey rsa:2048 -nodes -keyout key.pem -out cert.pem \
  -days 30 -subj /CN=localhost -addext subjectAltName=DNS:localhost
curl --cacert cert.pem https://localhost:3000/
```

## Related

- [How to enable HTTP/3](./enable-http3.md) on the same certificate.
- HTTP/2 without TLS: a server without a certificate accepts HTTP/2 from
  clients that start with it directly (`curl --http2-prior-knowledge`).
- [Protocols and TLS](../reference/platforms.md#protocols) in the reference.
