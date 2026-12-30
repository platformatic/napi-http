// What `npm run build:pgo` checks of its second build: that it used the
// profile of the first.
//
// The compiler looks each function up in the profile by its name, and the
// names carry a hash of how the crate was built. A second build that
// differs from the first (another --target, other profile settings) has
// other names: nothing is found, nothing of the profile is used, and the
// compiler says nothing unless it is asked to. The result is a plain build
// that looks like any other. So the second build asks (SAY_MISSING), and
// the answer is counted here.

import { readdirSync, readFileSync, statSync } from 'node:fs'
import { basename, extname, join } from 'node:path'

/** Makes the compiler name each function the profile has nothing for */
export const SAY_MISSING = '-Cllvm-args=-pgo-warn-missing-function'

// LLVM's words, after rustc's `warning: <module>:`
const MISSING = /no profile data available for function (\S+)/
// A function the profile knows, with other branches than it had: the
// sources changed between the two builds. Said without asking
const STALE = /function control flow change detected \(hash mismatch\) (\S+)/
/** Names kept to show where to look */
const EXAMPLES = 5
/**
 * The share of the profile's functions that may be without counts in a
 * build that is the profile's own. Here it is none of them; a build of
 * something else has a quarter (one crate's hash differs) or all of them.
 */
const TOLERATED = 0.02

/** Is this line of the compiler's output about a function and the profile? */
export function isProfileWarning(line) {
  return MISSING.test(line) || STALE.test(line)
}

/** Counts, in the output of a build, the functions the profile was not used for */
export function scan(output) {
  const found = { missing: 0, stale: 0, examples: [] }
  for (const line of output.split('\n')) {
    const missing = MISSING.exec(line)
    const stale = missing ? null : STALE.exec(line)
    if (missing) found.missing++
    else if (stale) found.stale++
    else continue
    if (found.examples.length < EXAMPLES) found.examples.push((missing ?? stale)[1])
  }
  return found
}

/** The number of functions of a profile, from what `llvm-profdata show` prints */
export function functionsOf(shown) {
  const total = /^Total functions: (\d+)/m.exec(shown)
  return total ? Number(total[1]) : 0
}

/**
 * The crates a build compiled with the profile, among what it wrote into
 * `targetDir` since `since` (milliseconds).
 *
 * The compiler lists the profile among what a crate was made of, in the
 * crate's .d file. Where cargo keeps those files changes from one version
 * to the next, so they are looked for everywhere; and if none lists it,
 * the options cargo wrote down for each crate (.json) are looked at.
 * `looked` says what was read, for when nothing is found.
 */
export function compiledWith(profile, targetDir, since) {
  const name = basename(profile)
  const read = { '.d': 0, '.json': 0 }
  const naming = { '.d': 0, '.json': 0 }
  for (const entry of readdirSync(targetDir, { recursive: true })) {
    const kind = extname(entry)
    if (!(kind in read)) continue
    const file = join(targetDir, entry)
    const stat = statSync(file)
    // A second of margin: file times are coarser than the clock on some systems
    if (!stat.isFile() || stat.mtimeMs < since - 1000) continue
    read[kind]++
    if (readFileSync(file, 'latin1').includes(name)) naming[kind]++
  }
  return {
    crates: naming['.d'] || naming['.json'],
    looked: `${read['.d']} .d files and ${read['.json']} .json files of this build in ${targetDir}`,
  }
}

/**
 * Did the build use the profile?
 * `missing` and `stale` are those of scan(), `functions` the number of
 * functions of the profile, `crates` what compiledWith() found.
 */
export function verdict({ missing, stale, functions, crates }) {
  if (functions === 0) {
    return { ok: false, message: 'the profile has no function in it' }
  }
  if (crates === 0) {
    return {
      ok: false,
      message: 'no crate was compiled with the profile: the option did not reach the compiler',
    }
  }
  const unused = missing + stale
  if (unused > functions * TOLERATED) {
    const why =
      stale > missing
        ? `${stale} functions changed since the profile was made, so the two builds are not of the same sources`
        : `the profile has nothing for ${missing} functions, so the two builds differ ` +
          '(their options, their target, or the profile settings in Cargo.toml) and the names of what they compile with them'
    return {
      ok: false,
      message: `the build did not use the profile: ${why} (${functions} functions in the profile, ${unused} compiled without it)`,
    }
  }
  return {
    ok: true,
    message: `the profile was used: ${crates} files of the build list it, ${unused} functions without counts of ${functions}`,
  }
}
