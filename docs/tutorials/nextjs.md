# Serve a Next.js application with napi-http

In this tutorial you will write a small Next.js application, build it, serve
it with `next start` on `node:http`, and then serve the same build through
napi-http without changing a file. The application will tell you what is
serving it, and you will watch a page arrive in two pieces over one
response.

You need Node.js 22 or later and `curl`, on Linux or macOS. You do not need
to have done the other tutorials.

## 1. Create the project

```bash
mkdir next-on-napi
cd next-on-napi
npm init -y
npm pkg set type=module
npm install next react react-dom napi-http
```

## 2. Write the application

Create a folder named `app`, and in it `layout.js`:

```js
export const metadata = { title: 'Next.js on napi-http' }

export default function RootLayout({ children }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  )
}
```

`app/server.js`, which finds out what serves the application:

```js
import http from 'node:http'

// Next.js makes its server with http.createServer(). Ask the same function
// what it makes: a server of napi-http says which transport it runs on, a
// server of Node.js has no such property.
const transport = http.createServer().transport

export const servedBy = transport ? `napi-http (${transport})` : 'node:http'
```

`app/page.js`, the home page:

```js
import { servedBy } from './server'

// Rendered for each request, not once at build time
export const dynamic = 'force-dynamic'

export default function Home() {
  return (
    <main>
      <h1>Hello from Next.js</h1>
      <p>Served by {servedBy}</p>
    </main>
  )
}
```

And `app/api/server/route.js`, a route that answers JSON:

```js
import { servedBy } from '../../server'

export const dynamic = 'force-dynamic'

export function GET() {
  return Response.json({ servedBy })
}
```

## 3. Build it

```bash
npx next build
```

The output ends with the routes of the application:

```
Route (app)
┌ ƒ /
├ ○ /_not-found
└ ƒ /api/server
```

## 4. Serve it on `node:http`

```bash
npx next start -H 127.0.0.1
```

```
▲ Next.js 16.5.3
- Local:         http://127.0.0.1:3000
- Network:       http://127.0.0.1:3000
✓ Ready in 122ms
```

In a second terminal:

```bash
curl http://127.0.0.1:3000/api/server
```

```
{"servedBy":"node:http"}
```

This is Next.js as you know it. Stop it with Ctrl+C.

## 5. Serve it with napi-http

Start the same build again, with one variable in front:

```bash
NODE_OPTIONS='--require napi-http/compat/register' npx next start -H 127.0.0.1
```

Next.js prints what it printed before. Ask the application again:

```bash
curl http://127.0.0.1:3000/api/server
```

```
{"servedBy":"napi-http (local)"}
```

The preload replaced `http.createServer` before Next.js loaded, so the
server Next.js made is one of napi-http. Open
<http://127.0.0.1:3000/> in a browser: the page says the same.

Stop the server with Ctrl+C.

## 6. Stream a page

Create `app/slow/page.js`, a page whose second half takes a second:

```js
import { Suspense } from 'react'

export const dynamic = 'force-dynamic'

async function Late() {
  await new Promise((resolve) => setTimeout(resolve, 1000))
  return <p>...and this came a second later, on the same response.</p>
}

export default function Slow() {
  return (
    <main>
      <h1>This came first</h1>
      <Suspense fallback={<p>Waiting...</p>}>
        <Late />
      </Suspense>
    </main>
  )
}
```

Build and start again:

```bash
npx next build
NODE_OPTIONS='--require napi-http/compat/register' npx next start -H 127.0.0.1
```

In the second terminal, ask `curl` when the first byte came and when the
response ended:

```bash
curl -s -N -o /dev/null -w '%{time_starttransfer} first byte, %{time_total} total\n' http://127.0.0.1:3000/slow
```

```
0.008303 first byte, 1.007687 total
```

The heading left the server at once and the rest a second later: napi-http
sent each piece of the response when Next.js wrote it. In a browser you see
"Waiting..." turn into the late paragraph.

Stop the server with Ctrl+C.

## 7. Make it the way the application starts

Set the scripts of the project:

```bash
npm pkg set scripts.build="next build"
npm pkg set scripts.start="NODE_OPTIONS='--require napi-http/compat/register' next start -H 127.0.0.1"
```

```bash
npm start
curl http://127.0.0.1:3000/api/server
```

```
{"servedBy":"napi-http (local)"}
```

## What you built

A Next.js application with a page, a route and a streamed page, served by
napi-http with one variable in its start command, and by `node:http`
without it.

## Where to go next

- [How to run an existing application on napi-http](../how-to/run-existing-apps.md)
  covers the other frameworks, and how to choose the transport.
- [Differences from `node:http`](../../compat/README.md) lists what the
  compatibility layer does not do like Node.js.
- [Where the speed comes from](../explanation/performance.md) explains what
  changes for an application like this one, and what does not.
- [The framework suites](../reference/framework-suites.md) lists what of
  Next.js is checked on napi-http on every change.
