# Examples

Each example is one file that runs from a checkout of this repository,
after `npm install` and `npm run build`. It listens on `PORT` (default 3000) and prints its address.

```bash
node examples/hello.js
curl http://127.0.0.1:3000/
```

| File                                           | What it shows                                                                                    | Guide                                                                          |
| ---------------------------------------------- | ------------------------------------------------------------------------------------------------ | ------------------------------------------------------------------------------ |
| [`hello.js`](hello.js)                         | The smallest server                                                                              | [Build your first server](../docs/tutorials/first-server.md)                   |
| [`streaming.js`](streaming.js)                 | A request body read as it arrives, and a response written in parts                               | [How to stream request and response bodies](../docs/how-to/stream-bodies.md)   |
| [`https.js`](https.js)                         | HTTPS with a key and a certificate; HTTP/2 for the clients that offer it                         | [How to serve HTTPS and HTTP/2](../docs/how-to/serve-https.md)                 |
| [`http3.js`](http3.js)                         | HTTP/3 on the same port number, and the package's HTTP/3 client                                  | [How to enable HTTP/3](../docs/how-to/enable-http3.md)                         |
| [`node-http.js`](node-http.js)                 | An application written for `node:http`, served by napi-http through the preload, without changes | [How to run an existing application](../docs/how-to/run-existing-apps.md)      |
| [`websocket.js`](websocket.js)                 | `ws` on the `node:http` compat server                                                            | [How to use WebSockets](../docs/how-to/use-websockets.md)                      |
| [`graceful-shutdown.js`](graceful-shutdown.js) | Stopping on `SIGTERM` without dropping the requests in flight                                    | [How to shut a server down gracefully](../docs/how-to/shut-down-gracefully.md) |
| [`worker-threads.js`](worker-threads.js)       | A server in each worker thread, all on one port with `reusePort` (Linux)                         | [How to use more than one core](../docs/how-to/use-more-cores.md)              |

The examples load the package from the checkout. In an application, the
modules are:

| In the examples                 | In an application                   |
| ------------------------------- | ----------------------------------- |
| `require('../server.js')`       | `require('napi-http')`              |
| `require('../compat/index.js')` | `require('napi-http/compat')`       |
| `require('../http3.js')`        | `require('napi-http/http3.js')`     |
| `node -r ./compat/register.js`  | `node -r napi-http/compat/register` |

`__test__/examples.spec.ts` runs every example and checks what it answers:
an example that stops working fails the tests.
