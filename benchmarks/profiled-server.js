// napi-http batched server with JS profiler
// Start: node benchmarks/profiled-server.js
// Stop: kill -INT <pid> to save profile
import inspector from 'node:inspector'
import fs from 'node:fs'
import path from 'node:path'
import { fileURLToPath } from 'node:url'
import { createServer } from '../lib/batched.js'

const __dirname = path.dirname(fileURLToPath(import.meta.url))
const JS_PROFILE_FILE = path.join(__dirname, 'js-profile-latest.cpuprofile')
const session = new inspector.Session()
session.connect()

const server = createServer((req, res) => {
  res.statusCode = 200
  res.setHeader('Content-Type', 'text/plain')

  req.on('end', () => {
    res.end('Hello World')
  })
})

async function main() {
  const PORT = parseInt(process.env.PORT || '3002', 10)
  await server.listen(PORT, '127.0.0.1')
  const addr = server.address()
  console.log('Server listening on port ' + addr.port)
  console.log('PID:', process.pid)

  // Enable and start profiler
  await new Promise((resolve, reject) => {
    session.post('Profiler.enable', (err) => {
      if (err) reject(err)
      else resolve()
    })
  })

  await new Promise((resolve, reject) => {
    session.post('Profiler.start', (err) => {
      if (err) reject(err)
      else resolve()
    })
  })

  console.log('JS Profiler ACTIVE - send SIGINT to save profile')

  process.on('SIGINT', async () => {
    console.log('\nStopping JS profiler...')

    // Stop profiler
    const profile = await new Promise((resolve, reject) => {
      session.post('Profiler.stop', (err, result) => {
        if (err) reject(err)
        else resolve(result.profile)
      })
    })

    fs.writeFileSync(JS_PROFILE_FILE, JSON.stringify(profile))
    console.log('JS Profile saved to ' + JS_PROFILE_FILE)

    // Analyze profile - find top functions by self time
    const nodes = profile.nodes
    const samples = profile.samples

    // Count samples per node
    const sampleCounts = new Map()
    for (const nodeId of samples) {
      sampleCounts.set(nodeId, (sampleCounts.get(nodeId) || 0) + 1)
    }

    // Build node lookup
    const nodeById = new Map()
    for (const node of nodes) {
      nodeById.set(node.id, node)
    }

    // Sort by sample count
    const sorted = [...sampleCounts.entries()]
      .map(([nodeId, count]) => {
        const node = nodeById.get(nodeId)
        const fn = node.callFrame
        return {
          name: fn.functionName || '(anonymous)',
          url: fn.url || '(native)',
          line: fn.lineNumber,
          count,
          pct: (count / samples.length * 100).toFixed(1)
        }
      })
      .sort((a, b) => b.count - a.count)
      .slice(0, 30)

    console.log('\n=== Top 30 JS Functions by Self Time ===')
    console.log('-'.repeat(90))
    for (const fn of sorted) {
      const name = String(fn.name).substring(0, 45)
      const url = fn.url.includes('/') ? fn.url.split('/').pop() : fn.url
      const line = name.padEnd(45) + ' ' + String(fn.count).padEnd(6) + ' ' + fn.pct.padStart(5) + '% (' + url + ':' + fn.line + ')'
      console.log(line)
    }

    await server.close()
    process.exit(0)
  })
}

main().catch(err => {
  console.error('Error:', err)
  process.exit(1)
})
