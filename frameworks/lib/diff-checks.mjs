// Compares the answers a server gave to the Next.js checks with the answers
// of plain Node.js: { check: { status, headers, ...the rest } } on both sides.
//
// One difference is accepted and reported apart, as `framing`: a
// Content-Length where node:http sends `Transfer-Encoding: chunked` (the
// compat layer knows the length of a response written and ended in one go).
export function diffChecks(node, other) {
  let same = 0
  const differences = []
  const framing = []

  for (const check of Object.keys(node)) {
    const a = node[check]
    const b = other[check]
    if (b === undefined) {
      differences.push({ check, details: ['no answer'] })
      continue
    }

    const details = []
    let framed = false
    for (const key of new Set([...Object.keys(a), ...Object.keys(b)])) {
      if (key !== 'headers') {
        if (JSON.stringify(a[key]) !== JSON.stringify(b[key])) {
          details.push(`${key}: node ${JSON.stringify(a[key])}, here ${JSON.stringify(b[key])}`)
        }
        continue
      }
      const ah = a.headers ?? {}
      const bh = b.headers ?? {}
      framed =
        ah['transfer-encoding'] === 'chunked' &&
        ah['content-length'] === undefined &&
        bh['transfer-encoding'] === undefined &&
        bh['content-length'] !== undefined
      for (const name of new Set([...Object.keys(ah), ...Object.keys(bh)])) {
        if (framed && (name === 'transfer-encoding' || name === 'content-length')) continue
        if (JSON.stringify(ah[name]) !== JSON.stringify(bh[name])) {
          details.push(`header ${name}: node ${JSON.stringify(ah[name])}, here ${JSON.stringify(bh[name])}`)
        }
      }
    }

    if (details.length > 0) differences.push({ check, details })
    else {
      same++
      if (framed) framing.push(check)
    }
  }

  return { same, differences, framing }
}
