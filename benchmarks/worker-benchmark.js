const { Worker, isMainThread, parentPort, workerData } = require('worker_threads')
const autocannon = require('autocannon')
const path = require('path')

// Configuration
const BENCHMARK_CONFIG = {
  connections: 100,
  workers: 10,
  pipelining: 1,
  // pipelining: 10,
  duration: 10,
  warmup: { connections: 10, duration: 2 } // Warmup phase
}

// Request body for echo server tests (streaming mode)
// Use string for worker thread serialization compatibility
const ECHO_BODY = 'Hello from streaming benchmark! '.repeat(10)

// Server definitions - each gets a unique port to avoid conflicts
const SERVERS = [
  {
    name: 'Node.js HTTP (simple)',
    port: 3010,
    type: 'node-http',
    streaming: false
  },
  {
    name: 'napi-http-batched (simple)',
    port: 3011,
    type: 'napi-http-batched',
    streaming: false
  },
  {
    name: 'Node.js HTTP (streaming)',
    port: 3012,
    type: 'node-http',
    streaming: true
  },
  {
    name: 'napi-http-batched (streaming)',
    port: 3013,
    type: 'napi-http-batched',
    streaming: true
  }
]

// Worker code to run server
if (!isMainThread) {
  const { type, port, streaming } = workerData

  // Pre-allocate streaming data ONCE at startup (not per-request!)
  const STREAMING_DATA = Buffer.from('Hello from streaming! '.repeat(10))
  const CHUNK_SIZE = 50

  // Pre-compute chunk boundaries
  const CHUNKS = []
  for (let i = 0; i < STREAMING_DATA.length; i += CHUNK_SIZE) {
    CHUNKS.push(STREAMING_DATA.subarray(i, Math.min(i + CHUNK_SIZE, STREAMING_DATA.length)))
  }

  async function startServer() {
    if (type === 'node-http') {
      const http = require('http')

      const server = http.createServer((req, res) => {
        const chunks = []

        req.on('data', (chunk) => chunks.push(chunk))

        req.on('end', () => {
          res.statusCode = 200
          res.setHeader('Content-Type', 'text/plain')

          if (streaming) {
            // Echo server: stream back the request body chunks
            // If no body was sent, respond with the pre-allocated data
            if (chunks.length > 0) {
              for (let i = 0; i < chunks.length; i++) {
                res.write(chunks[i])
              }
              res.end()
            } else {
              // Use pre-allocated chunks (zero-copy subarray views)
              for (let i = 0; i < CHUNKS.length; i++) {
                res.write(CHUNKS[i])
              }
              res.end()
            }
          } else {
            res.end('Hello World')
          }
        })
      })

      return new Promise((resolve) => {
        server.listen(port, '127.0.0.1', () => {
          parentPort.postMessage({ type: 'ready', port })
          resolve(server)
        })
      })
    } else if (type === 'napi-http-batched') {
      const { createServer } = require('../lib/batched.js')

      const server = createServer((req, res) => {
        const chunks = []

        req.on('data', (chunk) => chunks.push(chunk))

        req.on('end', () => {
          res.statusCode = 200
          res.setHeader('Content-Type', 'text/plain')

          if (streaming) {
            // Echo server: stream back the request body chunks
            // If no body was sent, respond with the pre-allocated data
            if (chunks.length > 0) {
              for (let i = 0; i < chunks.length; i++) {
                res.write(chunks[i])
              }
              res.end()
            } else {
              // Use pre-allocated chunks (zero-copy subarray views)
              for (let i = 0; i < CHUNKS.length; i++) {
                res.write(CHUNKS[i])
              }
              res.end()
            }
          } else {
            res.end('Hello World')
          }
        })
      }, { collectStats: true })

      await server.listen(port, '127.0.0.1')
      parentPort.postMessage({ type: 'ready', port })
      return server
    }
  }

  let serverInstance = null

  startServer()
    .then((server) => {
      serverInstance = server
    })
    .catch((err) => {
      parentPort.postMessage({ type: 'error', error: err.message })
      process.exit(1)
    })

  // Keep worker alive
  parentPort.on('message', async (msg) => {
    if (msg.type === 'shutdown') {
      // Send stats back to main thread before shutting down (napi-http only)
      if (serverInstance && type === 'napi-http-batched' && serverInstance.getStatsSummary) {
        parentPort.postMessage({
          type: 'stats',
          stats: serverInstance.getStatsSummary()
        })
      }
      // Properly close the server to let pending tokio tasks complete
      // This prevents crashes when the worker is terminated
      if (serverInstance) {
        try {
          await serverInstance.close()
          // Give tokio tasks time to complete their cleanup
          await new Promise((resolve) => setTimeout(resolve, 100))
        } catch (e) {
          // Ignore close errors
        }
      }
      process.exit(0)
    }
  })
}

// Main thread code
if (isMainThread) {
  async function runBenchmark(serverConfig) {
    const { name, port, type, streaming } = serverConfig

    console.log(`\n${'='.repeat(60)}`)
    console.log(`Benchmarking: ${name}`)
    console.log('='.repeat(60))

    // Start server in worker
    const worker = new Worker(__filename, {
      workerData: { type, port, streaming }
    })

    // Wait for server to be ready
    await new Promise((resolve, reject) => {
      const timeout = setTimeout(() => {
        reject(new Error('Server startup timeout'))
      }, 10000)

      worker.on('message', (msg) => {
        if (msg.type === 'ready') {
          clearTimeout(timeout)
          resolve()
        } else if (msg.type === 'error') {
          clearTimeout(timeout)
          reject(new Error(msg.error))
        }
      })

      worker.on('error', (err) => {
        clearTimeout(timeout)
        reject(err)
      })
    })

    console.log(`Server started on port ${port}`)

    // Warmup phase
    console.log('Warming up...')
    await new Promise((resolve) => {
      const warmupConfig = {
        url: `http://127.0.0.1:${port}`,
        connections: BENCHMARK_CONFIG.warmup.connections,
        duration: BENCHMARK_CONFIG.warmup.duration,
        pipelining: 1
      }
      // For streaming tests, send POST with body to exercise echo server
      if (streaming) {
        warmupConfig.method = 'POST'
        warmupConfig.body = ECHO_BODY
      }
      const warmupInstance = autocannon(warmupConfig)
      warmupInstance.on('done', resolve)
    })

    // Small pause between warmup and benchmark
    await new Promise((resolve) => setTimeout(resolve, 500))

    // Run actual benchmark
    console.log(`Running benchmark (${BENCHMARK_CONFIG.duration}s, ${BENCHMARK_CONFIG.connections} connections, pipelining ${BENCHMARK_CONFIG.pipelining})...`)

    const result = await new Promise((resolve) => {
      const benchConfig = {
        url: `http://127.0.0.1:${port}`,
        connections: BENCHMARK_CONFIG.connections,
        pipelining: BENCHMARK_CONFIG.pipelining,
        duration: BENCHMARK_CONFIG.duration,
        workers: BENCHMARK_CONFIG.workers
      }
      // For streaming tests, send POST with body to exercise echo server
      if (streaming) {
        benchConfig.method = 'POST'
        benchConfig.body = ECHO_BODY
      }
      const instance = autocannon(benchConfig)

      autocannon.track(instance, { renderProgressBar: true })
      instance.on('done', resolve)
    })

    // Capture stats from worker before shutdown
    let batchStats = null
    const statsPromise = new Promise((resolve) => {
      const statsHandler = (msg) => {
        if (msg.type === 'stats') {
          batchStats = msg.stats
          worker.off('message', statsHandler)
          resolve()
        }
      }
      worker.on('message', statsHandler)
      // Timeout for stats
      setTimeout(resolve, 500)
    })

    // Request clean shutdown - worker will call server.close()
    worker.postMessage({ type: 'shutdown' })

    // Wait for stats to arrive
    await statsPromise

    // Log batch stats if available (getSummary returns a formatted string)
    if (batchStats) {
      console.log('\n' + batchStats)
    }

    // Give it 1000ms to exit gracefully (close() needs time to drain tokio tasks)
    const exitPromise = new Promise((resolve) => worker.once('exit', resolve))
    const timeoutPromise = new Promise((resolve) => setTimeout(resolve, 1000))

    await Promise.race([exitPromise, timeoutPromise])
    await worker.terminate()

    // Extra delay to ensure port is fully released
    await new Promise((resolve) => setTimeout(resolve, 500))

    return {
      name,
      streaming,
      requests: result.requests,
      latency: result.latency,
      throughput: result.throughput,
      batchStats
    }
  }

  async function main() {
    console.log('='.repeat(60))
    console.log('HTTP Server Performance Benchmark')
    console.log('Using Worker Threads + Autocannon Programmatic API')
    console.log('='.repeat(60))

    const results = []

    // Run benchmarks sequentially
    for (const server of SERVERS) {
      try {
        const result = await runBenchmark(server)
        results.push(result)
      } catch (err) {
        console.error(`Failed to benchmark ${server.name}:`, err.message)
        results.push({ name: server.name, error: err.message })
      }

      // Pause between servers to let resources settle
      await new Promise((resolve) => setTimeout(resolve, 2000))
    }

    // Print summary
    console.log('\n' + '='.repeat(60))
    console.log('SUMMARY')
    console.log('='.repeat(60))

    // Group by streaming/non-streaming
    const simpleResults = results.filter((r) => !r.streaming && !r.error)
    const streamingResults = results.filter((r) => r.streaming && !r.error)

    console.log('\n--- Simple (non-streaming) ---')
    for (const r of simpleResults) {
      const avg = r.requests.average
      const p99Latency = r.latency.p99
      console.log(`${r.name}: ${avg.toFixed(0)} req/sec (p99 latency: ${p99Latency}ms)`)
    }

    if (simpleResults.length >= 2) {
      const nodeResult = simpleResults.find((r) => r.name.includes('Node.js'))
      const napiResult = simpleResults.find((r) => r.name.includes('napi-http'))
      if (nodeResult && napiResult) {
        const ratio = napiResult.requests.average / nodeResult.requests.average
        console.log(`=> napi-http is ${ratio.toFixed(2)}x ${ratio > 1 ? 'faster' : 'slower'} than Node.js`)
      }
    }

    console.log('\n--- Streaming ---')
    for (const r of streamingResults) {
      const avg = r.requests.average
      const p99Latency = r.latency.p99
      const stdev = r.requests.stddev
      console.log(
        `${r.name}: ${avg.toFixed(0)} req/sec (p99 latency: ${p99Latency}ms, stdev: ${stdev.toFixed(0)})`
      )
    }

    if (streamingResults.length >= 2) {
      const nodeResult = streamingResults.find((r) => r.name.includes('Node.js'))
      const napiResult = streamingResults.find((r) => r.name.includes('napi-http'))
      if (nodeResult && napiResult) {
        const ratio = napiResult.requests.average / nodeResult.requests.average
        console.log(`=> napi-http is ${ratio.toFixed(2)}x ${ratio > 1 ? 'faster' : 'slower'} than Node.js`)
      }
    }

    console.log('\n' + '='.repeat(60))
    console.log('Benchmark Complete')
    console.log('='.repeat(60))
  }

  main().catch(console.error)
}
