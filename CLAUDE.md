# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a Node.js native addon project built with **napi-rs**, which allows writing high-performance native modules in Rust. The project bridges JavaScript and Rust code using the N-API (Node-API) standard, ensuring ABI stability across Node.js versions.

**Project Goal:** Build a tokio-based HTTP server that is **2x faster** than Node.js native http module.

## Development Philosophy

### Performance-First

**Primary objective: Achieve 2x performance improvement over Node.js native HTTP module**

- All features must meet performance targets before moving to the next phase
- Continuous benchmarking is mandatory, not optional
- Performance regression tests run in CI on every PR
- Each implementation phase has a **performance gate** that must be passed

### Test-Driven Development (TDD)

**All code must be written following strict TDD:**

1. **Write test FIRST** - Before any implementation
2. **Watch it FAIL** - Confirms test is valid
3. **Write minimal code** - Just enough to pass
4. **Refactor** - Optimize while tests stay green
5. **Benchmark** - Validate performance after each feature

**Never write implementation code before writing the test.**

Example TDD cycle:
```javascript
// 1. Write test first
test('creates HTTP server', async () => {
  const server = createServer((req, res) => res.end('ok'))
  // ...test implementation
})

// 2. Run test - it fails ❌
// 3. Implement feature in Rust
// 4. Run test - it passes ✅
// 5. Refactor for performance
// 6. Run benchmark - validate 2x improvement
```

## Architecture

### Rust ↔ JavaScript Bridge

The project uses **napi-rs** to expose Rust functions to Node.js:

1. **Rust side** (`src/lib.rs`): Functions decorated with `#[napi]` macro are automatically exposed to JavaScript
   - Function names are converted from `snake_case` to `camelCase`
   - The `napi-derive` crate handles type conversions between Rust and JavaScript types

2. **JavaScript side** (`lib/index.js`): Auto-generated platform-specific loader
   - Detects platform/architecture at runtime
   - Loads the correct `.node` binary for the current system
   - Falls back to WASI if native binding unavailable
   - **This file is auto-generated** - do not edit manually

3. **TypeScript definitions** (`lib/index.d.ts`): Auto-generated type definitions
   - **Do not edit manually** - regenerated on each build

### Build System

The build process is managed by `@napi-rs/cli`:

- `npm run build` compiles Rust code to native `.node` binaries, in `lib/` next to the loader
- `npm run build:debug` builds without optimizations for development
- Binary name is configured in `package.json` under `napi.binaryName`
- Supported targets are listed in `napi.targets` array

### Cross-Platform Publishing

The project uses a **per-platform package** strategy:

- Each platform gets its own npm package, under the scope of the organization (e.g., `@platformatic/napi-http-darwin-arm64`; `napi.packageName` in `package.json`), while the main package is `napi-http`
- Main package includes all platform packages as `optionalDependencies`
- npm automatically downloads only the correct platform package
- The platform packages are not in the repository: the `publish` job makes them (`napi create-npm-dirs`) from `napi.targets` in `package.json`

## Development Commands

### Building

```bash
# Development build (unoptimized, faster compilation)
npm run build:debug

# Production build (optimized, slower compilation)
npm run build

# Production build, profile-guided: instrumented build, the load of
# benchmarks/pgo-train.mjs, then a build that uses what was counted
# (needs `rustup component add llvm-tools`; 10-30% faster than `npm run build`)
npm run build:pgo

# Build for specific target
npm run build -- --target x86_64-apple-darwin
```

### Testing

**IMPORTANT: Follow TDD - write tests before implementation!**

```bash
# Run all tests (uses Node.js native test runner)
npm test

# Run Rust unit tests
cargo test

# Run benchmarks (compare against Node.js baseline)
npm run bench

# Tests are in __test__/*.spec.ts
# Use node:test and node:assert - no external test framework
# Benchmarks are in benchmarks/ directory
```

**Test workflow:**
1. Write test in `__test__/*.spec.ts`
2. Run `npm test` - should FAIL
3. Implement feature in Rust (`src/lib.rs`)
4. Run `npm test` - should PASS
5. Run `npm run bench` - validate performance

**Test categories:**
- **Unit tests (Rust):** Test individual functions in `src/lib.rs`
- **Integration tests (JS):** Test full API in `__test__/*.spec.ts`
- **Performance tests:** Benchmarks comparing to Node.js http
- **Coverage target:** 90%+ for production-ready code

### Linting & Formatting

```bash
# Lint JavaScript/TypeScript
npm run lint

# Format all code (JS/TS, Rust, TOML)
npm run format

# Individual formatters:
npm run format:prettier  # JS/TS files
npm run format:rs        # Rust files (cargo fmt)
npm run format:toml      # TOML files (taplo)
```

## Code Style

### JavaScript/TypeScript

- Uses **Prettier** with custom config in package.json
- **OxLint** for linting (fast Rust-based linter)
- No semicolons, single quotes, trailing commas
- 120 character line width

### Rust

- Use `cargo fmt` for formatting
- Clippy enabled with `#![deny(clippy::all)]` in lib.rs
- Run `cargo clippy` to check for lints

### Pre-commit Hooks

- Uses **@fastify/pre-commit** (not Husky)
- Configured via `lint-staged` in package.json
- Automatically runs `oxlint --fix`, `prettier --write`, and `taplo format` on staged files

## CI/CD Workflow

### GitHub Actions Pipeline

The CI workflow (`.github/workflows/CI.yml`) runs on every push and PR:

1. **Lint job**: Runs oxlint, cargo fmt, and clippy
2. **Build job**: Builds for all platforms:
   - macOS (x64, ARM64)
   - Windows (x64, ARM64)
   - Linux (GNU and musl, x64 and ARM64)
3. **Test jobs**: Tests bindings on every platform, on Node.js 22, 24 and 26
4. **Publish job**: Publishes to npm when a version tag (`vX.Y.Z`) is pushed, after the other jobs passed on it

### Cross-compilation Notes

- **musl targets** use Zig for cross-compilation (`cargo-zigbuild`)
- **Linux builds** use Docker containers for testing
- Build artifacts are uploaded and downloaded between jobs

## Release Process

**Do not run `npm publish` manually!** The automated release process is:

1. Update version: `npm version [major|minor|patch]` (commits and creates the tag `vX.Y.Z`)
2. Push the commit and the tag: `git push origin main --follow-tags`
3. The CI run of the tag builds and tests every platform, then its `publish` job publishes the packages with npm's trusted publishing (no token)

See `docs/how-to/release.md` (setup of npm, what to do when a release fails, adding a platform).

## HTTP Server Implementation

This project implements a high-performance HTTP server using tokio and hyper in Rust, exposed to Node.js via napi-rs.

**API Design:**
```javascript
const { createServer } = require('napi-http')

const server = createServer((req, res) => {
  res.statusCode = 200
  res.setHeader('Content-Type', 'text/plain')
  res.end('Hello World')
})

server.listen(3000)
```

**Implementation phases** (all done; the plan they came from is in the git history):
- **Phase 0:** Benchmark infrastructure setup
- **Phase 1:** Basic HTTP/1.1 server (MVP)
- **Phase 2:** Request body streaming
- **Phase 3:** Response body streaming
- **Phase 4:** Performance optimization sprint
- **Phase 5:** HTTPS support
- **Phase 6:** Production polish

**Performance gates:** Each phase must achieve 2x performance vs Node.js http before proceeding.

## Important Files

- `src/lib.rs` - Rust implementation (edit this for native code)
- `server.js` - The package's entry: `createServer` on the local transport (`lib/local-batched.js`, `src/local_loop/`) on Unix, on the thread transport (`lib/batched.js`) on Windows; `lib/transport.js` decides
- `src/http3.rs` - HTTP/3 server (`http3: true`) and the HTTP/3 client behind `http3.js`
- `examples/` - Runnable examples, each checked by `__test__/examples.spec.ts`
- `__test__/*.spec.ts` - Tests using Node.js test runner (write tests FIRST)
- `benchmarks/` - Performance benchmarks vs Node.js baseline
- `scripts/build-pgo.mjs`, `benchmarks/pgo-train.mjs` - `npm run build:pgo` and the load it trains with: a new way of serving a request gets a step there
- `scripts/pgo-check.mjs` - What `npm run build:pgo` checks at its end: that the second build used the profile (it fails otherwise, in CI too)
- `compat/README.md` - The differences from `node:http` that remain on purpose in the compat layer (`compat/` for what is loaded, `lib/compat/` for the rest), by number (`A1`...)
- `docs/` - The user documentation, in the four parts of Diátaxis: `tutorials/`, `how-to/`, `reference/`, `explanation/` (index: `docs/README.md`). A page is one type only; the README is a landing page that links to them. Update the reference with the API, and check a tutorial by running its steps
- `SECURITY.md` - How vulnerabilities are reported (GitHub Security Advisories) and the threat model
- `frameworks/` - Express, Fastify, Next.js, `ws` and socket.io on the compat layer: `npm run test:frameworks` (see `frameworks/README.md`)
- `package.json` - npm configuration and napi-rs settings
- `Cargo.toml` - Rust dependencies and build config
- `lib/` - The JavaScript that is not loaded by name: the transports, the generated loader, and the compat layer's request, response and server classes (`lib/compat/`). The root has only what an application loads (`server.js`, `agent.js`, `http3.js`, and `compat/index.js` and `compat/register.js`) and their types
- `lib/index.js` - **Auto-generated** platform loader (do not edit)
- `lib/index.d.ts` - **Auto-generated** TypeScript types of the native binding (do not edit)
- `agent.js` - The HTTP client: an undici dispatcher on the local event loop (`src/local_loop/client.rs`), Unix only; undici is an optional peer dependency
- `scripts/release-check.mjs` - What the `publish` job and `prepublishOnly` check: every target of `napi.targets` has its binary, the tag is the version, the loader says that version, and every package has the license and the notice
- `scripts/license-files.mjs` - What the `publish` job runs after `napi create-npm-dirs`: it puts the `LICENSE` and the `NOTICE` of the repository in every platform package, and in its `files` (`release-check.mjs` refuses a package without them)
- `scripts/sync-version.mjs` - What `npm version` runs: it writes the new version in the generated loader (`lib/index.js`), the one change made there without a build
- `scripts/setup-publishing.sh` - The one-time setup of publishing (the `npm` environment on GitHub, the packages and their trusted publishers on npm): run by a maintainer, never by the CI
- `server.d.ts`, `compat/index.d.ts`, `http3.d.ts`, `agent.d.ts` - Hand-written types of the public API: update them with the API, `__test__/types/usage.ts` is checked against them

## TypeScript in Tests

- Tests use Node.js native TypeScript support (no transpilation needed)
- Test files can import from `../lib/index.js` (note the `.js` extension for ESM)
- No need for `ts-node` or other transpilers

## Dependencies

### Node.js

- Minimum: Node.js 12.22.0
- Recommended: Node.js 20+
- Uses native TypeScript support for tests

### Rust

- Requires latest stable Rust toolchain
- Uses `napi`, `napi-derive`, and `napi-build` crates
- Core HTTP implementation uses `tokio` and `hyper`

## When Working on This Codebase

### Critical Reminders

1. **Always follow TDD** - Write test before implementation, no exceptions
2. **Performance is critical** - Must achieve 2x improvement vs Node.js
3. **Benchmark after each feature** - Run `npm run bench` regularly
4. **Phase gates are mandatory** - Cannot proceed without meeting performance targets

### Before Writing Code

- [ ] Is there a test for this feature? If not, write it first
- [ ] Does the test fail? If not, the test is wrong
- [ ] After implementation, does the test pass?
- [ ] After optimization, does it still pass?
- [ ] Have you run benchmarks to validate performance?

### When Adding a New Feature

```
1. Write test in __test__/*.spec.ts (RED)
2. npm test (should FAIL)
3. Implement in src/lib.rs (GREEN)
4. npm test (should PASS)
5. Refactor for performance (REFACTOR)
6. npm test (should still PASS)
7. npm run bench (VALIDATE 2x improvement)
```

### Performance Expectations

Every feature must meet these targets vs Node.js http:
- **Throughput:** 2x requests/second
- **Latency:** 50% reduction (p50, p95, p99)
- **Memory:** 50% reduction under load
- **Regression tolerance:** <10% slower = FAIL

If benchmarks show <2x improvement:
1. Profile with flamegraph
2. Identify bottlenecks (likely FFI overhead, allocations)
3. Optimize hot paths
4. Re-benchmark
5. Repeat until 2x achieved
