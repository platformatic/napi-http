# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a Node.js native addon project built with **napi-rs**, which allows writing high-performance native modules in Rust. The project bridges JavaScript and Rust code using the N-API (Node-API) standard, ensuring ABI stability across Node.js versions.

## Architecture

### Rust ↔ JavaScript Bridge

The project uses **napi-rs** to expose Rust functions to Node.js:

1. **Rust side** (`src/lib.rs`): Functions decorated with `#[napi]` macro are automatically exposed to JavaScript
   - Function names are converted from `snake_case` to `camelCase` (e.g., `plus_100` → `plus100`)
   - The `napi-derive` crate handles type conversions between Rust and JavaScript types

2. **JavaScript side** (`index.js`): Auto-generated platform-specific loader
   - Detects platform/architecture at runtime
   - Loads the correct `.node` binary for the current system
   - Falls back to WASI if native binding unavailable
   - **This file is auto-generated** - do not edit manually

3. **TypeScript definitions** (`index.d.ts`): Auto-generated type definitions
   - **Do not edit manually** - regenerated on each build

### Build System

The build process is managed by `@napi-rs/cli`:

- `npm run build` compiles Rust code to native `.node` binaries
- `npm run build:debug` builds without optimizations for development
- Binary name is configured in `package.json` under `napi.binaryName`
- Supported targets are listed in `napi.targets` array

### Cross-Platform Publishing

The project uses a **per-platform package** strategy:

- Each platform gets its own npm package (e.g., `napi-http-darwin-arm64`)
- Main package includes all platform packages as `optionalDependencies`
- npm automatically downloads only the correct platform package
- See `npm/` directory for platform-specific package configurations

## Development Commands

### Building

```bash
# Development build (unoptimized, faster compilation)
npm run build:debug

# Production build (optimized, slower compilation)
npm run build

# Build for specific target
npm run build -- --target x86_64-apple-darwin
```

### Testing

```bash
# Run all tests (uses Node.js native test runner)
npm test

# Tests are in __test__/*.spec.ts
# Use node:test and node:assert - no external test framework
```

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
2. **Build job**: Cross-compiles for all platforms:
   - macOS (x64, ARM64)
   - Windows (x64)
   - Linux (GNU, musl)
3. **Test jobs**: Tests bindings on multiple Node.js versions (20, 22)
4. **Publish job**: Publishes to npm when version tags are pushed

### Cross-compilation Notes

- **musl targets** use Zig for cross-compilation (`cargo-zigbuild`)
- **Linux builds** use Docker containers for testing
- Build artifacts are uploaded and downloaded between jobs

## Release Process

**Do not run `npm publish` manually!** The automated release process is:

1. Update version: `npm version [major|minor|patch]`
2. Push changes: `git push` (GitHub Actions handles the rest)
3. CI will build all platform binaries and publish them

## Important Files

- `src/lib.rs` - Rust implementation (edit this for native code)
- `__test__/*.spec.ts` - Tests using Node.js test runner
- `package.json` - npm configuration and napi-rs settings
- `Cargo.toml` - Rust dependencies and build config
- `index.js` - **Auto-generated** platform loader (do not edit)
- `index.d.ts` - **Auto-generated** TypeScript types (do not edit)

## TypeScript in Tests

- Tests use Node.js native TypeScript support (no transpilation needed)
- Test files can import from `../index.js` (note the `.js` extension for ESM)
- No need for `ts-node` or other transpilers

## Dependencies

### Node.js

- Minimum: Node.js 12.22.0
- Recommended: Node.js 20+
- Uses native TypeScript support for tests

### Rust

- Requires latest stable Rust toolchain
- Uses `napi`, `napi-derive`, and `napi-build` crates
