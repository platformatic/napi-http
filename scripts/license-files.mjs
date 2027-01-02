// The license and the notice of the repository, in every platform package
// (the `publish` job of .github/workflows/CI.yml, after `napi
// create-npm-dirs`).
//
// A platform package (@platformatic/napi-http-linux-x64-gnu, ...) is a
// package of its own on npm: the binary, and nothing of the repository
// around it. Apache-2.0 asks that whoever receives the work receives the
// license, and the notice that comes with it. `napi create-npm-dirs` writes
// neither; and of the two npm takes only LICENSE by itself, so both are
// named in "files" of the package too.
//
// The main package has them from the repository: LICENSE by itself, NOTICE
// by "files" of package.json. scripts/release-check.mjs checks all of it
// before anything is published.
//
//   node scripts/license-files.mjs [--root DIR]

import { copyFileSync, existsSync, readFileSync, writeFileSync } from 'node:fs'
import { dirname, join, resolve } from 'node:path'
import { fileURLToPath, pathToFileURL } from 'node:url'
import { parseTriple } from '@napi-rs/cli'

export const LICENSE_FILES = ['LICENSE', 'NOTICE']

// Whether a package with this "files" has the file in it: every file when
// there is no list, and a license (or a readme) whatever the list says
export function isPacked(files, file) {
  if (!Array.isArray(files)) return true
  return files.includes(file) || /^(licen[sc]e|readme)(\.[^/]*)?$/i.test(file)
}

// Copies them into the directory of each target of package.json, and names
// them in its "files". Returns the directories. Nothing is written when
// something is missing.
export function addLicenseFiles({ root, npmDir = 'npm' } = {}) {
  const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'))
  const missing = LICENSE_FILES.filter((file) => !existsSync(join(root, file)))
  if (missing.length > 0) throw new Error(`${missing.join(' and ')} ${missing.length > 1 ? 'are' : 'is'} missing`)

  const dirs = (pkg.napi?.targets ?? []).map((triple) => ({
    triple,
    dir: join(npmDir, parseTriple(triple).platformArchABI),
  }))
  const without = dirs.filter(({ dir }) => !existsSync(join(root, dir, 'package.json')))
  if (without.length > 0) {
    throw new Error(
      `no package for ${without.map(({ triple, dir }) => `${triple} (${dir})`).join(', ')}: napi create-npm-dirs makes it`,
    )
  }

  for (const { dir } of dirs) {
    for (const file of LICENSE_FILES) copyFileSync(join(root, file), join(root, dir, file))
    const manifest = join(root, dir, 'package.json')
    const source = readFileSync(manifest, 'utf8')
    const platform = JSON.parse(source)
    const files = Array.isArray(platform.files) ? platform.files : []
    const added = LICENSE_FILES.filter((file) => !files.includes(file))
    // A package without "files" has everything already
    if (added.length === 0 || !Array.isArray(platform.files)) continue
    platform.files = [...files, ...added]
    // as napi wrote it: two spaces, and the end of file it had
    writeFileSync(manifest, JSON.stringify(platform, null, 2) + (source.endsWith('\n') ? '\n' : ''))
  }
  return dirs.map(({ dir }) => dir)
}

function main(argv) {
  let root = resolve(dirname(fileURLToPath(import.meta.url)), '..')
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--root') root = resolve(argv[++i])
    else {
      console.error(`license-files: unknown argument ${argv[i]}`)
      return 2
    }
  }
  try {
    const dirs = addLicenseFiles({ root })
    console.log(`license-files: ${LICENSE_FILES.join(' and ')} in ${dirs.length} platform packages`)
    return 0
  } catch (error) {
    console.error(`license-files: ${error.message}`)
    return 1
  }
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  process.exitCode = main(process.argv.slice(2))
}
