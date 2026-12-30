// What a release is checked for before `npm publish` (the `publish` job of
// .github/workflows/CI.yml, and `prepublishOnly`).
//
// The package is nothing without the binary of the platform, which comes
// from one package per target (napi-http-linux-x64-gnu, ...). `napi
// prepublish` publishes those from npm/<platform>/, and it skips, with a
// warning and nothing more, the ones whose binary is not there: the main
// package then goes out depending on a package that does not exist. So:
// every target of package.json has its directory, with a package of the
// right name and of this version, and a binary in it. And the tag that
// started the release is this version.
//
//   node scripts/release-check.mjs [--root DIR] [--ref TAG]
//
// In GitHub Actions it also writes `tag` (the dist-tag of npm: `next` for a
// prerelease, `latest` otherwise) and `version` to the outputs of its step.

import { appendFileSync, existsSync, readFileSync, statSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { parseTriple } from '@napi-rs/cli'

// MAJOR.MINOR.PATCH, a prerelease after `-`, build metadata after `+`
const VERSION = /^\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?(\+[0-9A-Za-z.-]+)?$/

export function distTag(version) {
  return VERSION.exec(version)?.[1] ? 'next' : 'latest'
}

export function check({ root, npmDir = 'npm', ref } = {}) {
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
    const expected = `${name}-${platformArchABI}`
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
    packages.push({ name: expected, triple, binary, size })
  }

  return { name, version, tag: distTag(String(version)), packages, problems }
}

function main(argv) {
  let root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
  let ref
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--root') root = resolve(argv[++i])
    else if (argv[i] === '--ref') ref = argv[++i]
    else {
      console.error(`release-check: unknown argument ${argv[i]}`)
      return 2
    }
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
