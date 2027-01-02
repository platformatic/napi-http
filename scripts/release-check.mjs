// What a release is checked for before `npm publish` (the `publish` job of
// .github/workflows/CI.yml, and `prepublishOnly`).
//
// The package is nothing without the binary of the platform, which comes
// from one package per target (@platformatic/napi-http-linux-x64-gnu, ...). `napi
// prepublish` publishes those from npm/<platform>/, and it skips, with a
// warning and nothing more, the ones whose binary is not there: the main
// package then goes out depending on a package that does not exist. So:
// every target of package.json has its directory, with a package of the
// right name and of this version, and a binary in it. And the tag that
// started the release is this version.
//
// The loader (lib/index.js) is the other place that has the version: the
// build writes it there, to compare with the version of the platform
// package it loads. `npm version` rewrites it (scripts/sync-version.mjs);
// a loader that says another version is a release made some other way.
//
// And every package goes out with the license and the notice of the
// repository (scripts/license-files.mjs puts them in the platform
// packages): the files are there, they are the repository's, and "files"
// does not leave them out.
//
//   node scripts/release-check.mjs [--root DIR] [--ref TAG]
//   node scripts/release-check.mjs [--root DIR] --names
//
// In GitHub Actions it also writes `tag` (the dist-tag of npm: `next` for a
// prerelease, `latest` otherwise) and `version` to the outputs of its step.
// With --names it checks nothing and prints the names of the packages of a
// release, the main one first: what scripts/setup-publishing.sh sets up.

import { appendFileSync, existsSync, readFileSync, statSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { parseTriple } from '@napi-rs/cli'
import { LICENSE_FILES, isPacked } from './license-files.mjs'

// MAJOR.MINOR.PATCH, a prerelease after `-`, build metadata after `+`
const VERSION = /^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$/

export function distTag(version) {
  return VERSION.exec(version)?.[1] ? 'next' : 'latest'
}

// Where the generated loader has the version: the comparison with the
// version of a platform package, and the message for when they differ.
// Two places per platform, all of one version.
const IN_LOADER = [/(bindingPackageVersion !== ')([^']+)(')/g, /(version mismatch, expected )(\S+)( but got )/g]

// The versions a loader says, in the order it says them: one, in a loader
// that is right
export function loaderVersions(source) {
  const found = []
  for (const place of IN_LOADER) {
    for (const match of source.matchAll(place)) found.push({ at: match.index, version: match[2] })
  }
  found.sort((a, b) => a.at - b.at)
  return [...new Set(found.map((f) => f.version))]
}

// The loader with another version in those places
export function loaderWithVersion(source, version) {
  if (loaderVersions(source).length === 0) throw new Error('the loader has no version in it')
  for (const place of IN_LOADER) source = source.replace(place, (_, before, __, after) => before + version + after)
  return source
}

// What the platform packages are named after: the main package, or
// `napi.packageName` (here a name with the scope of the organization, where
// the main package has none)
function platformPrefix(pkg) {
  return pkg.napi?.packageName ?? pkg.name
}

// The packages of a release: the main one, then one per target
export function packageNames({ root } = {}) {
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
  const prefix = platformPrefix(pkg)
  return [pkg.name, ...(pkg.napi?.targets ?? []).map((triple) => `${prefix}-${parseTriple(triple).platformArchABI}`)]
}

export function check({ root, npmDir = 'npm', loader = 'lib/index.js', ref } = {}) {
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
  const { name, version } = pkg
  const binaryName = pkg.napi?.binaryName ?? 'index'
  const problems = []
  const packages = []

  if (!VERSION.test(String(version))) problems.push(`the version of package.json, ${version}, is not a version`)

  if (ref != null) {
    const tag = String(ref).replace(/^refs\/tags\//, '')
    if (tag !== `v${version}`) {
      problems.push(`the release was started by ${ref}, and package.json is at ${version}: the tag must be v${version}`)
    }
  }

  if (!existsSync(join(root, loader))) {
    problems.push(`${loader} is missing (the build makes it)`)
  } else {
    const said = loaderVersions(readFileSync(join(root, loader), 'utf8'))
    if (said.length === 0) {
      problems.push(`${loader} has no version in it (the build writes it there)`)
    } else if (said.length > 1 || said[0] !== String(version)) {
      problems.push(
        `${loader} says ${said.join(' and ')}, and package.json is at ${version}: \`npm version\` keeps them the same (node scripts/sync-version.mjs)`,
      )
    }
  }

  // The license and the notice: what the main package has, the platform
  // packages are compared with
  const legal = new Map()
  for (const file of LICENSE_FILES) {
    if (!existsSync(join(root, file))) {
      problems.push(`${file} is missing: every package is published with it`)
    } else if (!isPacked(pkg.files, file)) {
      problems.push(`${file} is not in "files" of package.json: npm would leave it out of the package`)
    } else {
      legal.set(file, readFileSync(join(root, file)))
    }
  }

  for (const triple of pkg.napi?.targets ?? []) {
    const { platformArchABI } = parseTriple(triple)
    const dir = join(root, npmDir, platformArchABI)
    const manifest = join(dir, 'package.json')
    const where = `${triple} (${join(npmDir, platformArchABI)})`
    if (!existsSync(manifest)) {
      problems.push(`${where}: no package (napi create-npm-dirs makes it)`)
      continue
    }
    const platform = JSON.parse(readFileSync(manifest, 'utf8'))
    const expected = `${platformPrefix(pkg)}-${platformArchABI}`
    if (platform.name !== expected) {
      problems.push(`${where}: the package is named ${platform.name}, not ${expected}`)
      continue
    }
    if (platform.version !== version) {
      problems.push(`${where}: the package is at ${platform.version}, not ${version}`)
      continue
    }
    const binary = `${binaryName}.${platformArchABI}.node`
    const file = join(dir, binary)
    const size = existsSync(file) ? statSync(file).size : 0
    if (size === 0) {
      problems.push(
        `${where}: ${binary} is ${existsSync(file) ? 'empty' : 'missing'} (the build of ${triple} makes it)`,
      )
      continue
    }
    const wrong = []
    for (const [file, text] of legal) {
      if (!existsSync(join(dir, file))) wrong.push(`${file} is missing`)
      else if (!readFileSync(join(dir, file)).equals(text)) wrong.push(`${file} is not the one of the repository`)
      else if (!isPacked(platform.files, file)) wrong.push(`${file} is not in "files"`)
    }
    if (wrong.length > 0) {
      problems.push(`${where}: ${wrong.join(', ')} (node scripts/license-files.mjs puts them there)`)
      continue
    }
    packages.push({ name: expected, triple, binary, size })
  }

  return { name, version, tag: distTag(String(version)), packages, problems }
}

function main(argv) {
  let root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
  let ref
  let names = false
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--root') root = resolve(argv[++i])
    else if (argv[i] === '--ref') ref = argv[++i]
    else if (argv[i] === '--names') names = true
    else {
      console.error(`release-check: unknown argument ${argv[i]}`)
      return 2
    }
  }
  if (names) {
    for (const name of packageNames({ root })) console.log(name)
    return 0
  }
  const result = check({ root, ref })
  if (result.problems.length > 0) {
    console.error(`release-check: ${result.name}@${result.version} cannot be published`)
    for (const problem of result.problems) console.error(`  - ${problem}`)
    return 1
  }
  for (const { name, size } of result.packages) console.log(`  ${name}  ${(size / 1024 / 1024).toFixed(1)} MiB`)
  console.log(
    `release-check: ${result.name}@${result.version} with ${result.packages.length} platform packages, for the ${result.tag} tag of npm`,
  )
  if (process.env.GITHUB_OUTPUT) {
    appendFileSync(process.env.GITHUB_OUTPUT, `tag=${result.tag}\nversion=${result.version}\n`)
  }
  return 0
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  process.exitCode = main(process.argv.slice(2))
}
