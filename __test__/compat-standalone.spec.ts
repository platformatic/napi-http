import { test } from 'node:test'
import assert from 'node:assert'
import { spawnSync } from 'node:child_process'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'

// The compat preload replaces http.ServerResponse with the compat class.
// Code that builds a response by hand on that class, with a socket of its
// own and no server, must get what node:http gives it: light-my-request,
// which is Fastify's inject(), works that way.

const here = dirname(fileURLToPath(import.meta.url))
const fixture = join(here, 'fixtures', 'standalone-response.cjs')
const preload = join(here, '..', 'compat', 'register.js')

function run(env: Record<string, string>, preloaded: boolean) {
  const child = spawnSync(process.execPath, [...(preloaded ? ['--require', preload] : []), fixture], {
    encoding: 'utf8',
    timeout: 20_000,
    env: { ...process.env, NODE_OPTIONS: '', NAPI_HTTP_COMPAT_CLASSES: '', NAPI_HTTP_TRANSPORT: '', ...env },
  })
  assert.strictEqual(child.status, 0, child.stderr)
  return JSON.parse(child.stdout)
}

const expected = run({}, false)

test('the fixture describes node:http', () => {
  assert.match(expected['end(string)'].wire, /^HTTP\/1\.1 200 OK\r\nContent-Type: text\/plain\r\nDate: <date>\r\n/)
  assert.match(
    expected['writeHead, two writes, end'].wire,
    /Transfer-Encoding: chunked\r\n\r\n3\r\none\r\n3\r\ntwo\r\n0\r\n\r\n$/,
  )
  assert.strictEqual(expected['light-my-request'].statusCode, 200)
  assert.strictEqual(expected.server, 'served /x')
})

const skip = process.platform === 'win32' && 'LocalEventLoop is Unix-only'
// What the fixture printed under the preload, by transport (run once each)
const results: Record<string, any> = {}
for (const [transport, env] of [
  ['thread', {}],
  ['local', { NAPI_HTTP_TRANSPORT: 'local' }],
] as const) {
  for (const name of Object.keys(expected)) {
    test(
      `${transport}: under the preload, a response built by hand works like node:http's: ${name}`,
      { skip: transport === 'local' && skip },
      () => {
        const actual = (results[transport] ??= run(env, true))
        assert.deepStrictEqual(actual[name], expected[name])
      },
    )
  }
}
