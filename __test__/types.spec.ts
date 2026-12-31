import { test } from 'node:test'
import assert from 'node:assert'
import { execFile } from 'node:child_process'
import { createRequire } from 'node:module'
import { dirname, join } from 'node:path'
import { fileURLToPath } from 'node:url'
import { existsSync, readFileSync } from 'node:fs'

const require = createRequire(import.meta.url)
const here = dirname(fileURLToPath(import.meta.url))
const root = join(here, '..')

// The package's type declarations (server.d.ts, compat/index.d.ts,
// http3.d.ts, agent.d.ts) are written by hand. __test__/types/usage.ts is an
// application against them: tsc must accept it, and refuse what it marks
// with @ts-expect-error.
test('the type declarations accept what an application writes', async () => {
  const tsc = require.resolve('typescript/bin/tsc')
  const result = await new Promise<{ code: number | null; output: string }>((resolve) => {
    execFile(
      process.execPath,
      [tsc, '-p', join(here, 'types', 'tsconfig.json')],
      { cwd: root },
      (error, stdout, stderr) => {
        resolve({ code: error ? (error.code as number) : 0, output: stdout + stderr })
      },
    )
  })
  assert.strictEqual(result.output, '')
  assert.strictEqual(result.code, 0)
})

test('the package names its type declarations, and ships them', () => {
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
  assert.strictEqual(pkg.types, 'server.d.ts')
  for (const file of ['server.d.ts', 'http3.d.ts', 'compat/index.d.ts', 'agent.d.ts']) {
    assert.ok(existsSync(join(root, file)), `${file} exists`)
    assert.ok(
      pkg.files.some((entry: string) => entry === file || (entry.endsWith('/') && file.startsWith(entry))),
      `${file} is in "files"`,
    )
  }
})

test('every name the entry points export has a type', () => {
  // What the declarations leave out on purpose: the parsers and
  // serializers of the batch protocol, which batched.js exports for
  // local-batched.js and the compat layer
  const internal = new Set(Object.keys(require('../lib/batched.js')))
  for (const name of ['createServer', 'Server', 'Request', 'Response']) internal.delete(name)
  const declared = (file: string) => readFileSync(join(root, file), 'utf8')
  const check = (module: string, file: string, skip = new Set<string>()) => {
    const text = declared(file)
    for (const name of Object.keys(require(module))) {
      if (skip.has(name)) continue
      assert.match(
        text,
        new RegExp(`export (declare )?(function|class|const|type|interface) ${name}\\b`),
        `${file} declares ${name}`,
      )
    }
  }
  check('../server.js', 'server.d.ts', internal)
  check('../compat/index.js', 'compat/index.d.ts')
  check('../http3.js', 'http3.d.ts')
  check('../agent.js', 'agent.d.ts')
})

test('everything the package lists exists, and every module it loads is listed', () => {
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
  for (const entry of pkg.files) assert.ok(existsSync(join(root, entry)), `${entry}, which "files" lists, exists`)
  const shipped = (file: string) =>
    pkg.files.some((entry: string) => entry === file || (entry.endsWith('/') && file.startsWith(entry)))
  // What an application loads by name, and what those files load in turn
  const seen = new Set<string>()
  const visit = (file: string) => {
    if (seen.has(file)) return
    seen.add(file)
    assert.ok(shipped(file), `${file} is in "files"`)
    // The generated loader: what it loads is the binary of the platform
    if (file === 'lib/index.js') return
    for (const [, name] of readFileSync(join(root, file), 'utf8').matchAll(/require\('(\.{1,2}\/[^']+)'\)/g)) {
      const next = join(dirname(file), name).replaceAll('\\', '/')
      visit(next.endsWith('.js') ? next : `${next}.js`)
    }
  }
  for (const entry of ['server.js', 'agent.js', 'http3.js', 'compat/index.js', 'compat/register.js']) visit(entry)
})

test('an application that installs the package gets no dependency from somewhere else than the registry', () => {
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
  for (const group of ['dependencies', 'peerDependencies', 'optionalDependencies']) {
    for (const [name, range] of Object.entries<string>(pkg[group] ?? {})) {
      assert.doesNotMatch(range, /^(github:|git[+:]|https?:|file:)|\//, `${group}: ${name}@${range}`)
    }
  }
  // The agent is undici's dispatcher: the application brings its undici
  assert.ok(pkg.peerDependencies?.undici, 'undici is a peer dependency')
  assert.strictEqual(pkg.peerDependenciesMeta?.undici?.optional, true, 'which the servers do not need')
})
