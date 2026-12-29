// Express or Fastify, unchanged, on node:http or on the compat server.
// FRAMEWORK: express | fastify. Listens on PORT (default 3012) and prints
// "ready". Run it plain for node:http, or with the compat preload:
//
//   node -r ./compat/register.js benchmarks/frameworks.mjs
//   NAPI_HTTP_TRANSPORT=thread node -r ./compat/register.js benchmarks/frameworks.mjs
//
// benchmarks/frameworks.sh runs the whole comparison.
import { createRequire } from 'node:module'

const require = createRequire(import.meta.url)
const framework = process.env.FRAMEWORK || 'fastify'
const port = Number(process.env.PORT || 3012)

if (framework === 'express') {
  const express = require('express')
  const app = express()
  app.get('/', (req, res) => res.json({ hello: 'world' }))
  app.listen(port, '127.0.0.1', () => console.log('ready'))
} else if (framework === 'fastify') {
  const fastify = require('fastify')()
  fastify.get('/', async () => ({ hello: 'world' }))
  await fastify.listen({ port, host: '127.0.0.1' })
  console.log('ready')
} else {
  throw new Error(`Unknown FRAMEWORK: ${framework}`)
}
