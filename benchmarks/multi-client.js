// Multi-process benchmark driver.
//
// A single autocannon process saturates one core at roughly 50-55k req/s,
// which silently caps any server faster than that. This driver spawns several
// autocannon processes in parallel and sums their throughput so the server,
// not the client, is what gets measured.
//
// Usage: node benchmarks/multi-client.js <url> [clients=3] [connsPerClient=170] [duration=8]
const { spawn } = require('child_process')
const path = require('path')

const url = process.argv[2] || 'http://127.0.0.1:3002/'
const clients = parseInt(process.argv[3] || '3', 10)
const conns = parseInt(process.argv[4] || '170', 10)
const duration = parseInt(process.argv[5] || '8', 10)

const autocannonBin = path.join(__dirname, '..', 'node_modules', '.bin', 'autocannon')

function runClient() {
  return new Promise((resolve, reject) => {
    const p = spawn(autocannonBin, ['-d', String(duration), '-c', String(conns), '-p', '10', '--json', url], {
      stdio: ['ignore', 'pipe', 'inherit'],
    })
    let out = ''
    p.stdout.on('data', (d) => (out += d))
    p.on('error', reject)
    p.on('exit', () => {
      try {
        const r = JSON.parse(out)
        resolve({
          rps: r.requests.total / r.duration,
          p50: r.latency.p50,
          p99: r.latency.p99,
          errors: r.errors + r.non2xx,
        })
      } catch (err) {
        reject(err)
      }
    })
  })
}

async function main() {
  console.log(`${clients} clients x ${conns} conns, pipelining 10, ${duration}s -> ${url}`)
  const results = await Promise.all(Array.from({ length: clients }, runClient))
  const total = results.reduce((a, r) => a + r.rps, 0)
  const errors = results.reduce((a, r) => a + r.errors, 0)
  for (const r of results) {
    console.log(`  client: ${Math.round(r.rps)} req/s  p50=${r.p50}ms p99=${r.p99}ms errors=${r.errors}`)
  }
  console.log(`TOTAL: ${Math.round(total)} req/s  (errors: ${errors})`)
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
