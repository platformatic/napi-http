#!/usr/bin/env node
/**
 * Parse macOS `sample` command output to calculate self-time for functions.
 * Self-time = samples at this node minus sum of samples at direct children.
 *
 * Usage: node scripts/parse-sample.js /tmp/native-sample.txt [top_n]
 */

import { readFileSync } from 'fs'

const file = process.argv[2] || '/tmp/native-sample.txt'
const topN = parseInt(process.argv[3] || '30', 10)

const content = readFileSync(file, 'utf8')
const lines = content.split('\n')

// Track self-time per function per thread
const threadSelfTimes = new Map() // threadName -> Map(funcName -> selfTime)
const threadTotalSamples = new Map() // threadName -> totalSamples
let inCallGraph = false
let currentThread = null
let currentThreadSamples = 0
let currentNodes = []

function processThread() {
  if (currentNodes.length === 0 || !currentThread) return

  const selfTimes = new Map()

  // Calculate self-time for each node in this thread
  // Self-time = samples at a node that have NO children (leaf in that branch)
  for (let i = 0; i < currentNodes.length; i++) {
    const node = currentNodes[i]

    // Check if this node has any direct children
    let hasChildren = false
    if (i + 1 < currentNodes.length && currentNodes[i + 1].depth > node.depth) {
      hasChildren = true
    }

    if (!hasChildren) {
      // Leaf node - all its samples are self-time
      const existing = selfTimes.get(node.key) || 0
      selfTimes.set(node.key, existing + node.samples)
    } else {
      // Has children - calculate self-time as samples minus direct children sum
      let childSum = 0
      for (let j = i + 1; j < currentNodes.length; j++) {
        if (currentNodes[j].depth <= node.depth) break
        if (currentNodes[j].depth === node.depth + 1) {
          childSum += currentNodes[j].samples
        }
      }
      const selfTime = node.samples - childSum
      if (selfTime > 0) {
        const existing = selfTimes.get(node.key) || 0
        selfTimes.set(node.key, existing + selfTime)
      }
    }
  }

  threadSelfTimes.set(currentThread, selfTimes)
  threadTotalSamples.set(currentThread, currentThreadSamples)
  currentNodes = []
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
    continue
  }

  // Match call stack lines
  const match = line.match(/^(\s*[\s+!:|]*)(\d+)\s+(.+)$/)
  if (!match) continue

  const [, prefix, samplesStr, rest] = match
  const samples = parseInt(samplesStr, 10)

  // Calculate depth from prefix - count actual tree symbols
  const depth = (prefix.match(/[+!:|]/g) || []).length

  // Extract function name - strip offset and address
  let funcName = rest
    .replace(/\s+\+\s+\d+(?:,\d+)*\s*(?:\[0x[0-9a-f,]+\])?$/i, '')
    .replace(/\s*\[0x[0-9a-f,]+\]$/i, '')
    .trim()

  // Extract module if present
  const moduleMatch = funcName.match(/\(in\s+([^)]+)\)/)
  const module = moduleMatch ? moduleMatch[1] : ''

  // Clean function name
  funcName = funcName.replace(/\s*\(in\s+[^)]+\)\s*/g, ' ').trim()

  const key = module ? `${funcName} (${module})` : funcName
  currentNodes.push({ depth, samples, key })
}

// Output per-thread breakdown
console.log(`\n${'='.repeat(100)}`)
console.log(`SELF-TIME ANALYSIS BY THREAD (Top ${topN} per thread)`)
console.log(`${'='.repeat(100)}`)

// Sort threads: MainThread first, then by sample count descending
const sortedThreads = [...threadSelfTimes.keys()].sort((a, b) => {
  if (a.includes('MainThread')) return -1
  if (b.includes('MainThread')) return 1
  return (threadTotalSamples.get(b) || 0) - (threadTotalSamples.get(a) || 0)
})

for (const threadName of sortedThreads) {
  const selfTimes = threadSelfTimes.get(threadName)
  const totalSamples = threadTotalSamples.get(threadName) || 1

  console.log(`\n\n--- ${threadName} (${totalSamples} samples, ~${(totalSamples / 1000).toFixed(1)}s) ---`)
  console.log('Self-Time   %      Function')
  console.log('-'.repeat(90))

  const sorted = [...selfTimes.entries()].sort((a, b) => b[1] - a[1])

  for (let i = 0; i < Math.min(topN, sorted.length); i++) {
    const [func, samples] = sorted[i]
    const pct = ((samples / totalSamples) * 100).toFixed(1)
    console.log(`${samples.toString().padStart(9)}  ${pct.padStart(5)}%  ${func.slice(0, 70)}`)
  }

  // Show napi-http specific entries for this thread
  const napiEntries = sorted.filter(([name]) =>
    name.includes('napi-http') || name.includes('<unknown binary>')
  )
  if (napiEntries.length > 0) {
    console.log(`\n  Native (napi-http) entries:`)
    for (const [func, samples] of napiEntries.slice(0, 10)) {
      const pct = ((samples / totalSamples) * 100).toFixed(1)
      console.log(`  ${samples.toString().padStart(7)}  ${pct.padStart(5)}%  ${func.slice(0, 68)}`)
    }
  }
}

// Also show aggregated view across all threads
console.log(`\n\n${'='.repeat(100)}`)
console.log(`AGGREGATED SELF-TIME (all threads combined)`)
console.log(`${'='.repeat(100)}`)

const aggregatedSelfTimes = new Map()
let totalAllThreads = 0

for (const [threadName, selfTimes] of threadSelfTimes) {
  totalAllThreads += threadTotalSamples.get(threadName) || 0
  for (const [func, samples] of selfTimes) {
    const existing = aggregatedSelfTimes.get(func) || 0
    aggregatedSelfTimes.set(func, existing + samples)
  }
}

const aggregatedSorted = [...aggregatedSelfTimes.entries()].sort((a, b) => b[1] - a[1])

console.log(`\nTotal samples across all threads: ${totalAllThreads}`)
console.log(`NOTE: >100% means function appears in multiple threads\n`)
console.log('Self-Time   %      Function')
console.log('-'.repeat(90))

// Get main thread samples for percentage calculation
const mainThreadSamples = threadTotalSamples.get([...threadTotalSamples.keys()].find(k => k.includes('MainThread'))) || totalAllThreads

for (let i = 0; i < Math.min(topN, aggregatedSorted.length); i++) {
  const [func, samples] = aggregatedSorted[i]
  const pct = ((samples / mainThreadSamples) * 100).toFixed(1)
  console.log(`${samples.toString().padStart(9)}  ${pct.padStart(5)}%  ${func.slice(0, 70)}`)
}

console.log('\n')
