import { test } from 'node:test'
import assert from 'node:assert'
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'
import { SAY_MISSING, isProfileWarning, scan, functionsOf, compiledWith, verdict } from '../scripts/pgo-check.mjs'

// `npm run build:pgo` builds twice, and the second build uses what the
// first one counted. When the two builds differ (another target, other
// profile settings, other sources) the compiler finds nothing in the
// profile for the functions it compiles, uses none of it, and says so only
// when asked: the build is a plain one, and nothing shows. These are the
// lines it prints when asked, as rustc 1.99 prints them.
const MISSING = [
  'warning: napi_http.2d9b1c0a5f3e7a44-cgu.0: no profile data available for function _RINvCs4ds6F0Hopfc_9napi_http13response_bodyNtB2_9PartsBodyEB2_ Hash = 844982796950093491 up to 0 count discarded',
  'warning: build_script_build.dea27ff9c04e2593-cgu.0: no profile data available for function _RINvNtCs8ZKwes1zzDd_3std2rt10lang_startuECsj74W6n2dy2R_18build_script_build Hash = 742261418966908927 up to 0 count discarded',
]
const STALE =
  'warning: a.9bf3a81ee43cda2c-cgu.0: function control flow change detected (hash mismatch) _RNvCsdo7UPqIVOZA_1a4work Hash = 844982797531852716 up to 1335 count discarded'
const OTHER = [
  '   Compiling hyper v1.13.1',
  'warning: unused variable: `x`',
  '    Finished `release` profile [optimized] target(s) in 1m 16s',
]
const SHOW = [
  'Instrumentation level: IR  entry_first = 0  instrument_loop_entries = 0',
  'Total functions: 12720',
  'Maximum function count: 27430184',
  'Maximum internal block count: 26760144',
].join('\n')

test('the compiler is asked to say which functions the profile has nothing for', () => {
  assert.match(SAY_MISSING, /^-Cllvm-args=-pgo-warn-missing-function$/)
})

test('the lines about the profile are told from the rest of the output', () => {
  for (const line of [...MISSING, STALE]) assert.strictEqual(isProfileWarning(line), true, line)
  for (const line of [...OTHER, '']) assert.strictEqual(isProfileWarning(line), false, line)
  // Windows ends its lines with a carriage return too
  assert.strictEqual(isProfileWarning(`${STALE}\r`), true)
})

test('the functions without counts and those that changed are counted', () => {
  const output = [OTHER[0], MISSING[0], '', MISSING[1], '', OTHER[1], STALE, '', OTHER[2]].join('\n')
  const found = scan(output)
  assert.strictEqual(found.missing, 2)
  assert.strictEqual(found.stale, 1)
  // Some of their names, to show where to look
  assert.deepStrictEqual(found.examples, [
    '_RINvCs4ds6F0Hopfc_9napi_http13response_bodyNtB2_9PartsBodyEB2_',
    '_RINvNtCs8ZKwes1zzDd_3std2rt10lang_startuECsj74W6n2dy2R_18build_script_build',
    '_RNvCsdo7UPqIVOZA_1a4work',
  ])
  assert.deepStrictEqual(scan(output.replaceAll('\n', '\r\n')), found)
  assert.deepStrictEqual(scan(OTHER.join('\n')), { missing: 0, stale: 0, examples: [] })
})

test('only a few names are kept, however many functions there are', () => {
  const output = Array.from({ length: 3000 }, (_, i) => MISSING[0].replace('PartsBody', `Parts${i}`)).join('\n\n')
  const found = scan(output)
  assert.strictEqual(found.missing, 3000)
  assert.strictEqual(found.examples.length, 5)
})

test('the number of functions of a profile is read from what llvm-profdata shows', () => {
  assert.strictEqual(functionsOf(SHOW), 12720)
  assert.strictEqual(functionsOf(SHOW.replaceAll('\n', '\r\n')), 12720)
  assert.strictEqual(functionsOf('nothing of the kind'), 0)
})

test('a build that found its functions in the profile passes', () => {
  const result = verdict({ missing: 0, stale: 0, functions: 12720, crates: 80 })
  assert.strictEqual(result.ok, true)
  assert.match(result.message, /80 files/)
  // A handful of functions the training never compiled the same way is not
  // a build of something else
  assert.strictEqual(verdict({ missing: 40, stale: 3, functions: 12720, crates: 80 }).ok, true)
})

test('a build whose functions are not in the profile fails, and says how many', () => {
  // What a build for another target than the instrumented one gave here
  const result = verdict({ missing: 3276, stale: 0, functions: 12720, crates: 80 })
  assert.strictEqual(result.ok, false)
  assert.match(result.message, /3276/)
  assert.match(result.message, /12720/)
})

test('a build of sources that changed since the profile fails', () => {
  const result = verdict({ missing: 0, stale: 900, functions: 12720, crates: 80 })
  assert.strictEqual(result.ok, false)
  assert.match(result.message, /900/)
})

test('a build that no crate read the profile for fails', () => {
  const result = verdict({ missing: 0, stale: 0, functions: 12720, crates: 0 })
  assert.strictEqual(result.ok, false)
  assert.match(result.message, /no crate/i)
})

test('an empty profile fails', () => {
  assert.strictEqual(verdict({ missing: 0, stale: 0, functions: 0, crates: 80 }).ok, false)
})

// What a build leaves in its folder, wherever cargo puts it: 1.99 has the
// .d files in release/deps, 1.101 somewhere else
function built(t, files) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pgo-check-'))
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }))
  for (const [name, content] of Object.entries(files)) {
    const file = path.join(dir, ...name.split('/'))
    fs.mkdirSync(path.dirname(file), { recursive: true })
    fs.writeFileSync(file, content)
  }
  return dir
}
const PROFILE = path.join('somewhere', 'target', 'pgo', 'merged.profdata')
const WITH = `out/deps/libhyper.rlib: src/lib.rs ${PROFILE}\n\nsrc/lib.rs:\n${PROFILE}:\n`
const WITHOUT = 'out/deps/libhyper.rlib: src/lib.rs\n\nsrc/lib.rs:\n'

test('the crates compiled with the profile are those whose .d file lists it', (t) => {
  const dir = built(t, {
    'x86_64-unknown-linux-gnu/release/deps/hyper-1a2b.d': WITH,
    'x86_64-unknown-linux-gnu/release/deps/napi_http.d': WITH,
    // A build script is compiled for the host, without it
    'release/build/aws-lc-sys-3c4d/build_script_main-3c4d.d': WITHOUT,
    'x86_64-unknown-linux-gnu/release/deps/libhyper-1a2b.rlib': 'not read',
  })
  const found = compiledWith(PROFILE, dir, Date.now() - 60_000)
  assert.strictEqual(found.crates, 2)
  assert.match(found.looked, /3 \.d files/)
})

test('they are found wherever the build puts its files', (t) => {
  const dir = built(t, {
    'x86_64-unknown-linux-gnu/release/build/hyper/1a2b/deps/hyper.d': WITH,
    'x86_64-unknown-linux-gnu/release/build/napi_http/5e6f/deps/napi_http.d': WITH,
  })
  assert.strictEqual(compiledWith(PROFILE, dir, Date.now() - 60_000).crates, 2)
})

test('a build whose .d files do not list the profile is known by the options cargo wrote down', (t) => {
  const dir = built(t, {
    'release/deps/hyper-1a2b.d': WITHOUT,
    'release/.fingerprint/hyper-1a2b/lib-hyper.json': JSON.stringify({
      rustflags: ['--cfg', 'tokio_unstable', `-Cprofile-use=${PROFILE}`],
    }),
    'release/.fingerprint/cc-9a8b/lib-cc.json': JSON.stringify({ rustflags: [] }),
  })
  assert.strictEqual(compiledWith(PROFILE, dir, Date.now() - 60_000).crates, 1)
})

test('what an earlier build left does not count', (t) => {
  const dir = built(t, { 'release/deps/hyper-1a2b.d': WITH, 'release/deps/tokio-7f7f.d': WITH })
  const old = new Date(Date.now() - 3_600_000)
  fs.utimesSync(path.join(dir, 'release', 'deps', 'hyper-1a2b.d'), old, old)
  assert.strictEqual(compiledWith(PROFILE, dir, Date.now() - 60_000).crates, 1)
})

test('a build without the profile has no crate compiled with it, and what was looked at is said', (t) => {
  const dir = built(t, {
    'release/deps/hyper-1a2b.d': WITHOUT,
    'release/.fingerprint/hyper-1a2b/lib-hyper.json': JSON.stringify({ rustflags: [] }),
  })
  const found = compiledWith(PROFILE, dir, Date.now() - 60_000)
  assert.strictEqual(found.crates, 0)
  assert.match(found.looked, /1 \.d files/)
  assert.match(found.looked, /1 \.json files/)
})
