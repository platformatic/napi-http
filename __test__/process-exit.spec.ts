import { test } from 'node:test'
import assert from 'node:assert'
import { spawn } from 'node:child_process'
import { join, dirname } from 'node:path'
import { fileURLToPath } from 'node:url'

const fixture = join(dirname(fileURLToPath(import.meta.url)), 'fixtures', 'exit-with-connections.cjs')

// The LocalEventLoop transports are Unix-only
const local = process.platform !== 'win32'
const impls = ['exchange', 'compat thread', ...(local ? ['local batched', 'local', 'compat local'] : [])]

for (const name of impls) {
  test(`${name}: process.exit() with connections open exits quietly`, async () => {
    const child = spawn(process.execPath, [fixture, name], { stdio: ['ignore', 'pipe', 'pipe'] })
    let stdout = ''
    let stderr = ''
    child.stdout.on('data', (chunk) => (stdout += chunk))
    child.stderr.on('data', (chunk) => (stderr += chunk))
    const [code, signal] = await new Promise((resolve) => child.on('close', (code, signal) => resolve([code, signal])))
    assert.strictEqual(stderr, '')
    assert.strictEqual(stdout, 'exiting\n')
    assert.strictEqual(signal, null)
    assert.strictEqual(code, 0)
  })
}
