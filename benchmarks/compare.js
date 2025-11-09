// Benchmark comparison script
import { spawn } from 'node:child_process'
import { setTimeout as sleep } from 'node:timers/promises'
import autocannon from 'autocannon'

const WARMUP_DURATION = 2 // seconds
const BENCHMARK_DURATION = 10 // seconds
const CONNECTIONS = 100
const PIPELINING = 10

async function startServer(script, port) {
  return new Promise((resolve, reject) => {
    const proc = spawn('node', [script], {
      env: { ...process.env, PORT: port },
      stdio: ['ignore', 'pipe', 'pipe'],
    })

    let started = false

    proc.stdout.on('data', (data) => {
      if (!started && data.toString().includes('listening')) {
        started = true
        resolve(proc)
      }
    })

    proc.stderr.on('data', (data) => {
      console.error(`Server error: ${data}`)
    })

    proc.on('error', reject)

    sleep(5000).then(() => {
      if (!started) {
        reject(new Error(`Server ${script} failed to start within timeout`))
      }
    })
  })
}

async function runBenchmark(url, name) {
  console.log(`\n🔥 Warming up ${name}...`)
  await autocannon({
    url,
    connections: CONNECTIONS,
    pipelining: PIPELINING,
    duration: WARMUP_DURATION,
  })

  console.log(`\n📊 Benchmarking ${name}...`)
  const result = await autocannon({
    url,
    connections: CONNECTIONS,
    pipelining: PIPELINING,
    duration: BENCHMARK_DURATION,
  })

  console.log(`\n${name} raw result:`, {
    requestsMean: result.requests?.mean,
    latency: result.latency,
    throughputMean: result.throughput?.mean,
  })

  return {
    name,
    requestsPerSecond: result.requests.mean,
    latency: {
      mean: result.latency.mean,
      p50: result.latency.p50,
      p95: result.latency.p97_5, // autocannon uses p97_5 instead of p95
      p99: result.latency.p99,
    },
    throughput: result.throughput.mean,
  }
}

async function main() {
  console.log('🚀 Starting HTTP Server Benchmark Comparison\n')
  console.log(`Configuration:`)
  console.log(`  - Connections: ${CONNECTIONS}`)
  console.log(`  - Pipelining: ${PIPELINING}`)
  console.log(`  - Warmup: ${WARMUP_DURATION}s`)
  console.log(`  - Benchmark Duration: ${BENCHMARK_DURATION}s\n`)

  // Start Node.js HTTP server
  console.log('Starting Node.js HTTP server...')
  const nodeServer = await startServer('./benchmarks/node-http.js', '3000')

  // Wait for server to be fully ready
  await sleep(1000)

  // Benchmark Node.js
  const nodeResults = await runBenchmark('http://127.0.0.1:3000', 'Node.js HTTP')

  // Cleanup
  nodeServer.kill()
  await sleep(1000)

  // Start napi-http server
  console.log('\nStarting napi-http server...')
  const napiServer = await startServer('./benchmarks/napi-http.js', '3001')

  // Wait for server to be fully ready
  await sleep(1000)

  // Benchmark napi-http
  const napiResults = await runBenchmark('http://127.0.0.1:3001', 'napi-http')

  if (!napiResults || !napiResults.requestsPerSecond) {
    console.error('napi-http benchmark failed or returned invalid results')
    console.error('napiResults:', napiResults)
    process.exit(1)
  }

  // Cleanup
  napiServer.kill()

  // Calculate improvement
  const improvement = ((napiResults.requestsPerSecond - nodeResults.requestsPerSecond) / nodeResults.requestsPerSecond) * 100
  const latencyImprovement = ((nodeResults.latency.mean - napiResults.latency.mean) / nodeResults.latency.mean) * 100

  // Print results
  console.log('\n\n' + '='.repeat(80))
  console.log('📈 BENCHMARK RESULTS')
  console.log('='.repeat(80))

  console.log('\n🔵 Node.js HTTP:')
  console.log(`  Requests/sec: ${nodeResults.requestsPerSecond.toFixed(2)}`)
  console.log(`  Latency (mean): ${nodeResults.latency.mean.toFixed(2)}ms`)
  console.log(`  Latency (p50): ${nodeResults.latency.p50.toFixed(2)}ms`)
  console.log(`  Latency (p95): ${nodeResults.latency.p95.toFixed(2)}ms`)
  console.log(`  Latency (p99): ${nodeResults.latency.p99.toFixed(2)}ms`)
  console.log(`  Throughput: ${(nodeResults.throughput / 1024 / 1024).toFixed(2)} MB/s`)

  console.log('\n🟢 napi-http:')
  console.log(`  Requests/sec: ${napiResults.requestsPerSecond.toFixed(2)}`)
  console.log(`  Latency (mean): ${napiResults.latency.mean.toFixed(2)}ms`)
  console.log(`  Latency (p50): ${napiResults.latency.p50.toFixed(2)}ms`)
  console.log(`  Latency (p95): ${napiResults.latency.p95.toFixed(2)}ms`)
  console.log(`  Latency (p99): ${napiResults.latency.p99.toFixed(2)}ms`)
  console.log(`  Throughput: ${(napiResults.throughput / 1024 / 1024).toFixed(2)} MB/s`)

  console.log('\n📊 Comparison:')
  console.log(`  Throughput improvement: ${improvement > 0 ? '+' : ''}${improvement.toFixed(2)}%`)
  console.log(`  Latency improvement: ${latencyImprovement > 0 ? '+' : ''}${latencyImprovement.toFixed(2)}%`)

  const multiplier = napiResults.requestsPerSecond / nodeResults.requestsPerSecond

  console.log(`\n  napi-http is ${multiplier.toFixed(2)}x ${multiplier >= 1 ? 'FASTER' : 'SLOWER'} than Node.js`)

  console.log('\n' + '='.repeat(80))

  // Performance gate check
  if (multiplier >= 2.0) {
    console.log('\n✅ PERFORMANCE GATE PASSED: >=2x faster than Node.js HTTP')
    process.exit(0)
  } else {
    console.log(`\n❌ PERFORMANCE GATE FAILED: ${multiplier.toFixed(2)}x is below 2x requirement`)
    console.log('   Further optimization needed!')
    process.exit(1)
  }
}

main().catch((err) => {
  console.error('Benchmark error:', err)
  process.exit(1)
})
