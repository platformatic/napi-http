#!/usr/bin/env node
/**
 * Profiling runner for napi-http benchmarks.
 *
 * Starts the server, runs load generation with autocannon, profiles with macOS `sample`,
 * and presents the results in a user-friendly format showing top costly stacks per thread.
 *
 * Usage: node profile-runner.js [options]
 *
 * Options:
 *   --duration <s>     Benchmark duration in seconds (default: 12)
 *   --connections <n>  Number of connections (default: 100)
 *   --pipelining <n>   Pipelining factor (default: 10)
 *   --server <path>    Server script to run (default: benchmarks/napi-http-batched-streaming.js)
 *   --port <n>         Server port (default: 3002)
 *   --top <n>          Show top N stacks per thread (default: 5)
 *   --threshold <n>    Minimum self-time % to show (default: 10)
 */

import { spawn, execSync } from 'child_process'
import { readFileSync } from 'fs'
import { fileURLToPath } from 'url'
import { dirname, join } from 'path'

const __filename = fileURLToPath(import.meta.url)
const __dirname = dirname(__filename)

// Parse command line arguments
const args = process.argv.slice(2)
const config = {
  duration: 12,
  connections: 100,
  pipelining: 10,
  server: 'benchmarks/napi-http-batched-streaming.js',
  port: 3002,
  top: 5,
  threshold: 10
}

for (let i = 0; i < args.length; i++) {
  switch (args[i]) {
    case '--duration':
      config.duration = parseInt(args[++i], 10)
      break
    case '--connections':
      config.connections = parseInt(args[++i], 10)
      break
    case '--pipelining':
      config.pipelining = parseInt(args[++i], 10)
      break
    case '--server':
      config.server = args[++i]
      break
    case '--port':
      config.port = parseInt(args[++i], 10)
      break
    case '--top':
      config.top = parseInt(args[++i], 10)
      break
    case '--threshold':
      config.threshold = parseFloat(args[++i])
      break
    case '--help':
    case '-h':
      console.log(`
Profiling runner for napi-http benchmarks.

Usage: node profile-runner.js [options]

Options:
  --duration <s>     Benchmark duration in seconds (default: 12)
  --connections <n>  Number of connections (default: 100)
  --pipelining <n>   Pipelining factor (default: 10)
  --server <path>    Server script to run (default: benchmarks/napi-http-batched-streaming.js)
  --port <n>         Server port (default: 3002)
  --top <n>          Show top N stacks per thread (default: 5)
  --threshold <n>    Minimum self-time % to show (default: 10)
`)
      process.exit(0)
  }
}

const SAMPLE_FILE = '/tmp/profile-runner-sample.txt'

// ANSI colors
const colors = {
  reset: '\x1b[0m',
  bold: '\x1b[1m',
  dim: '\x1b[2m',
  red: '\x1b[31m',
  green: '\x1b[32m',
  yellow: '\x1b[33m',
  blue: '\x1b[34m',
  magenta: '\x1b[35m',
  cyan: '\x1b[36m',
  white: '\x1b[37m'
}

function c(color, text) {
  return `${colors[color]}${text}${colors.reset}`
}

/**
 * Parse macOS sample output and extract call stacks with self-time.
 * Returns per-thread analysis with full stack traces.
 *
 * Self-time is only attributed to LEAF nodes (functions where samples were actually spent).
 * Non-leaf nodes may have small self-time if their samples exceed the sum of children
 * (typically indicates time spent in the function itself between child calls).
 */
function parseSampleOutput(content) {
  const lines = content.split('\n')
  const threads = new Map() // threadName -> { totalSamples, stacks: Map(stackKey -> { samples, stack }) }

  let inCallGraph = false
  let currentThread = null
  let currentThreadSamples = 0
  let nodes = [] // Array of { depth, samples, func } for current thread

  function processThread() {
    if (!currentThread || nodes.length === 0) return

    const thread = { totalSamples: currentThreadSamples, stacks: new Map() }

    // Process each node to calculate self-time
    for (let i = 0; i < nodes.length; i++) {
      const node = nodes[i]

      // Check if this node has any children (next node with greater depth)
      const hasChildren = i + 1 < nodes.length && nodes[i + 1].depth > node.depth

      let selfTime
      if (!hasChildren) {
        // TRUE LEAF node - all its samples are self-time
        selfTime = node.samples
      } else {
        // Has children - self-time = samples minus sum of direct children
        let childSum = 0
        for (let j = i + 1; j < nodes.length; j++) {
          if (nodes[j].depth <= node.depth) break // Past this subtree
          if (nodes[j].depth === node.depth + 1) {
            childSum += nodes[j].samples
          }
        }
        selfTime = node.samples - childSum
      }

      // Only record nodes with actual self-time
      if (selfTime > 0) {
        // Build the full stack trace from root to this node
        const stack = []
        let targetDepth = node.depth

        // Walk backwards through nodes to build the path
        for (let j = i; j >= 0; j--) {
          if (nodes[j].depth <= targetDepth) {
            stack.unshift(nodes[j].func)
            targetDepth = nodes[j].depth - 1
            if (targetDepth < 0) break
          }
        }

        const key = stack.join(' → ')
        const existing = thread.stacks.get(key) || { samples: 0, stack }
        existing.samples += selfTime
        thread.stacks.set(key, existing)
      }
    }

    threads.set(currentThread, thread)
    nodes = []
  }

  for (const line of lines) {
    if (line.startsWith('Call graph:')) {
      inCallGraph = true
      continue
    }

    if (line.startsWith('Total number')) {
      processThread()
      break
    }

    if (!inCallGraph) continue

    // Match thread lines like: "    7311 Thread_36577446: MainThread"
    const threadMatch = line.match(/^\s+(\d+)\s+(Thread_\d+:\s*\S*)/)
    if (threadMatch) {
      processThread()
      currentThreadSamples = parseInt(threadMatch[1], 10)
      currentThread = threadMatch[2]
      nodes = []
      continue
    }

    // Match call stack lines - format: "      +!:  1234  funcName  (in module) + offset [addr]"
    const match = line.match(/^(\s*[\s+!:|]*)(\d+)\s+(.+)$/)
    if (!match) continue

    const [, prefix, samplesStr, rest] = match
    const samples = parseInt(samplesStr, 10)

    // Calculate depth from prefix content
    // macOS sample format uses increasing prefix length for depth:
    // "    + " = depth 1, "    +   " = depth 2, "    +     " = depth 3, etc.
    // OR uses tree symbols: "    +         ! " adds a ! for branching
    //
    // The key insight: total prefix length determines depth after initial 4-space indent
    // Each depth level adds ~2 characters (space + optional tree symbol)
    const afterInitialIndent = prefix.slice(4) // Remove "    " initial indent
    const depth = Math.max(1, Math.ceil(afterInitialIndent.length / 2))

    // Extract function name - clean up offset and address info
    let funcName = rest
      .replace(/\s+\+\s+\d+(?:,\d+)*\s*(?:\[0x[0-9a-f,]+\])?$/i, '')
      .replace(/\s*\[0x[0-9a-f,]+\]$/i, '')
      .trim()

    // Extract module if present
    const moduleMatch = funcName.match(/\(in\s+([^)]+)\)/)
    const module = moduleMatch ? moduleMatch[1] : ''

    // Clean function name
    funcName = funcName.replace(/\s*\(in\s+[^)]+\)\s*/g, ' ').trim()

    // Simplify very long function names
    // if (funcName.length > 60) {
    //   funcName = funcName.substring(0, 57) + '...'
    // }

    const key = module ? `${funcName} (${module})` : funcName
    nodes.push({ depth, samples, func: key })
  }

  return threads
}

/**
 * Classify a thread based on its name
 */
function classifyThread(name) {
  if (name.includes('MainThread')) return { type: 'main', label: 'JS Main Thread' }
  if (name.includes('tokio-runtime-worker')) return { type: 'tokio', label: 'Tokio Worker' }
  if (name.includes('V8Worker')) return { type: 'v8', label: 'V8 Worker' }
  if (name.includes('DelayedTaskScheduler')) return { type: 'scheduler', label: 'Task Scheduler' }
  if (name.includes('SignalInspector')) return { type: 'inspector', label: 'Inspector' }
  return { type: 'other', label: name }
}

/**
 * Format a stack trace for display - flat list, no nesting
 */
function formatStack(stack, indent = '    ') {
  const lines = []
  for (let i = 0; i < stack.length; i++) {
    const func = stack[i]
    const frameNum = String(i).padStart(2, ' ')
    const isLast = i === stack.length - 1

    // Color code based on source
    let colored = func
    if (func.includes('napi-http') || func.includes('<unknown binary>')) {
      colored = c('cyan', func)
    } else if (func.includes('node)') || func.includes('Builtins_')) {
      colored = c('yellow', func)
    } else if (func.includes('libsystem_') || func.includes('dylib)')) {
      colored = c('dim', func)
    }

    // Mark the leaf frame (where time is actually spent)
    const marker = isLast ? c('red', '→ ') : '  '
    lines.push(`${indent}${marker}${c('dim', frameNum + ':')} ${colored}`)
  }
  return lines.join('\n')
}

/**
 * Print analysis results
 */
function printResults(threads, config) {
  console.log('\n' + c('bold', '═'.repeat(100)))
  console.log(c('bold', '  PROFILE ANALYSIS'))
  console.log(c('bold', '═'.repeat(100)))
  console.log(`\n  Config: ${config.connections} connections, pipelining ${config.pipelining}, ${config.duration}s duration`)
  console.log(`  Showing top ${config.top} stacks with self-time >= ${config.threshold}%\n`)

  // Sort threads: MainThread first, then tokio workers, then others
  const sortedThreads = [...threads.entries()].sort((a, b) => {
    const aClass = classifyThread(a[0])
    const bClass = classifyThread(b[0])
    const order = { main: 0, tokio: 1, v8: 2, scheduler: 3, inspector: 4, other: 5 }
    return (order[aClass.type] || 5) - (order[bClass.type] || 5)
  })

  for (const [threadName, data] of sortedThreads) {
    const classification = classifyThread(threadName)
    const { totalSamples, stacks } = data

    // Skip threads with no useful stacks
    if (stacks.size === 0) continue

    // Sort stacks by self-time
    const sortedStacks = [...stacks.values()]
      .sort((a, b) => b.samples - a.samples)
      .filter(s => (s.samples / totalSamples) * 100 >= config.threshold)
      .slice(0, config.top)

    if (sortedStacks.length === 0) continue

    // Thread header
    const headerColor = classification.type === 'main' ? 'green' :
                        classification.type === 'tokio' ? 'magenta' : 'white'
    console.log(c('bold', '─'.repeat(100)))
    console.log(c('bold', c(headerColor, `  ${classification.label}`)) +
                c('dim', ` (${threadName}) - ${totalSamples} samples (~${(totalSamples / 1000).toFixed(1)}s)`))
    console.log(c('bold', '─'.repeat(100)))

    // Print top stacks
    for (let i = 0; i < sortedStacks.length; i++) {
      const { samples, stack } = sortedStacks[i]
      const pct = ((samples / totalSamples) * 100).toFixed(1)

      console.log(`\n  ${c('bold', `#${i + 1}`)} ${c('red', `${pct}%`)} self-time (${samples} samples)`)
      console.log(c('dim', `  Stack trace (${stack.length} frames, caller → callee):`))

      // Show full stack - all frames are useful context
      console.log(formatStack(stack))
    }

    console.log('')
  }

  // Summary
  console.log(c('bold', '═'.repeat(100)))
  console.log(c('bold', '  THREAD SUMMARY'))
  console.log(c('bold', '═'.repeat(100)))

  let totalAllSamples = 0
  for (const [, data] of sortedThreads) {
    totalAllSamples += data.totalSamples
  }

  console.log('')
  for (const [threadName, data] of sortedThreads) {
    const classification = classifyThread(threadName)
    const pct = ((data.totalSamples / totalAllSamples) * 100).toFixed(1)

    // Calculate busy vs idle based on self-time in idle functions
    const idlePatterns = ['kevent', '__psynch_cvwait', 'semaphore_wait', 'uv_cond_wait', 'pthread_cond_wait', 'BlockingPop']
    let idleSamples = 0
    let totalSelfTime = 0
    for (const [, stackData] of data.stacks) {
      totalSelfTime += stackData.samples
      const lastFunc = stackData.stack[stackData.stack.length - 1] || ''
      if (idlePatterns.some(p => lastFunc.includes(p))) {
        idleSamples += stackData.samples
      }
    }
    // Use total self-time if we have it, otherwise use totalSamples
    const baseForPct = totalSelfTime > 0 ? totalSelfTime : data.totalSamples
    const busyPct = Math.max(0, Math.min(100, ((baseForPct - idleSamples) / baseForPct) * 100)).toFixed(0)

    const bar = '█'.repeat(Math.round(parseFloat(pct) / 2)) + '░'.repeat(50 - Math.round(parseFloat(pct) / 2))
    console.log(`  ${classification.label.padEnd(20)} ${pct.padStart(5)}% ${bar} (~${busyPct}% busy)`)
  }
  console.log('')
}

async function main() {
  console.log(c('bold', '\n  napi-http Profile Runner'))
  console.log(c('dim', '  ─────────────────────────'))
  console.log(`  Server: ${config.server}`)
  console.log(`  Port: ${config.port}`)
  console.log(`  Duration: ${config.duration}s`)
  console.log(`  Connections: ${config.connections}`)
  console.log(`  Pipelining: ${config.pipelining}\n`)

  // Kill any existing node processes on our port
  try {
    execSync(`pkill -9 node 2>/dev/null || true`, { stdio: 'ignore' })
    await new Promise(r => setTimeout(r, 1000))
  } catch (e) {
    // Ignore
  }

  // Start the server
  console.log(c('cyan', '▶ Starting server...'))
  const serverPath = join(__dirname, config.server)
  const server = spawn('node', [serverPath], {
    env: { ...process.env, PORT: config.port.toString() },
    stdio: ['ignore', 'pipe', 'pipe']
  })

  let serverPid = server.pid

  // Wait for server to be ready
  await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error('Server startup timeout')), 10000)

    server.stdout.on('data', (data) => {
      const output = data.toString()
      if (output.includes('listening')) {
        clearTimeout(timeout)
        resolve()
      }
    })

    server.stderr.on('data', (data) => {
      console.error(c('red', 'Server stderr: ' + data.toString()))
    })

    server.on('error', (err) => {
      clearTimeout(timeout)
      reject(err)
    })
  })

  console.log(c('green', `✓ Server running (PID: ${serverPid})`))

  // Start autocannon in background
  console.log(c('cyan', '▶ Starting load generator...'))
  const loadDuration = config.duration + 3 // Run load slightly longer than profiling
  const autocannon = spawn('npx', [
    'autocannon',
    '-c', config.connections.toString(),
    '-p', config.pipelining.toString(),
    '-d', loadDuration.toString(),
    `http://127.0.0.1:${config.port}`
  ], {
    stdio: ['ignore', 'pipe', 'pipe']
  })

  // Wait a moment for load to ramp up
  await new Promise(r => setTimeout(r, 1000))
  console.log(c('green', '✓ Load generator running'))

  // Run the profiler
  console.log(c('cyan', `▶ Profiling for ${config.duration} seconds...`))
  try {
    execSync(`sample ${serverPid} ${config.duration} 1 -file ${SAMPLE_FILE}`, {
      stdio: ['ignore', 'ignore', 'ignore']
    })
  } catch (e) {
    console.error(c('red', 'Failed to run sample command: ' + e.message))
    console.error(c('yellow', 'Make sure you have the macOS developer tools installed.'))
    server.kill('SIGKILL')
    autocannon.kill('SIGKILL')
    process.exit(1)
  }
  console.log(c('green', '✓ Profile captured'))

  // Wait for autocannon to finish and capture results
  let benchmarkResult = ''
  autocannon.stdout.on('data', (data) => {
    benchmarkResult += data.toString()
  })

  await new Promise(resolve => {
    autocannon.on('close', resolve)
    // Also set a timeout
    setTimeout(resolve, (loadDuration + 5) * 1000)
  })

  // Clean up
  server.kill('SIGKILL')
  autocannon.kill('SIGKILL')

  // Extract throughput from autocannon output
  const throughputMatch = benchmarkResult.match(/Avg\s+Stdev.*?\n.*?(\d+(?:\.\d+)?)\s+(\d+(?:\.\d+)?)/s)
  if (throughputMatch) {
    console.log(c('cyan', `\n  Benchmark: ~${Math.round(parseFloat(throughputMatch[1]))} req/sec average`))
  }

  // Parse and display results
  console.log(c('cyan', '▶ Analyzing profile...'))
  const sampleContent = readFileSync(SAMPLE_FILE, 'utf8')
  const threads = parseSampleOutput(sampleContent)

  printResults(threads, config)

  console.log(c('dim', `\n  Profile saved to: ${SAMPLE_FILE}`))
  console.log(c('dim', '  TIP: For better native symbol resolution, run: npm run build:debug'))
  console.log(c('green', '✓ Done\n'))
}

main().catch(err => {
  console.error(c('red', 'Error: ' + err.message))
  process.exit(1)
})
