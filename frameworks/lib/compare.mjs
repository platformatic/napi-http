// Decides whether a framework run is green.
//
// - failed: the tests that failed on this transport
// - upstream: the ones among them that fail on plain Node.js too (the
//   framework's suite and this version of Node.js disagree: not ours)
// - known: the entries of known-failures.json for the framework. An entry
//   without `transports` holds for both transports.
//
// - conditions: what holds on this machine (see conditions() in tools.mjs).
//   An entry with `when` counts only where that condition holds.
//
// A run is green when every failure is known or upstream, and every known
// failure still fails: a fix has to take its entry off the list, so the list
// never claims more than what is broken. `flaky` entries may pass.
export function compare({ transport, failed, upstream, known, conditions = {} }) {
  const here = known.filter((entry) => applies(entry, transport, conditions))
  const byTest = new Map(here.map((entry) => [entry.test, entry]))
  const upstreamSet = new Set(upstream)
  const failedSet = new Set(failed)

  const expected = []
  const notOurs = []
  const regressions = []
  for (const test of failedSet) {
    if (byTest.has(test)) expected.push(byTest.get(test))
    else if (upstreamSet.has(test)) notOurs.push(test)
    else regressions.push(test)
  }
  const fixed = here.filter((entry) => !failedSet.has(entry.test) && entry.flaky !== true)

  return { ok: regressions.length === 0 && fixed.length === 0, regressions, expected, upstream: notOurs, fixed }
}

// Whether a known-failures entry counts for this transport on this machine
export function applies(entry, transport, conditions = {}) {
  if (entry.transports !== undefined && !entry.transports.includes(transport)) return false
  return entry.when === undefined || conditions[entry.when] === true
}
