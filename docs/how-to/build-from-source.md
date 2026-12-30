# How to build napi-http from source

This guide shows how to build the native addon from a checkout of the
repository, run its tests, and make the profile-guided build that the
released binaries are. It assumes Git, Node.js 22 or later, and a terminal.

## Prerequisites

- The stable [Rust toolchain](https://rustup.rs).
- A C compiler: the TLS library (aws-lc) is C and assembly.
- For the profile-guided build only: `rustup component add llvm-tools`.

## Build and test

```bash
git clone https://github.com/platformatic/napi-http.git
cd napi-http
npm install
npm run build        # release build
npm test             # the tests, with the Node.js test runner
```

`npm run build:debug` is an unoptimised build that compiles faster. Use it
while you work on the code, not to measure.

Before you send a change:

```bash
npm run lint         # oxlint
npm run format       # prettier, cargo fmt, taplo
cargo clippy
cargo test           # the unit tests of the Rust side
```

## Make the profile-guided build

```bash
npm run build:pgo
```

It builds the addon instrumented, serves the load of
`benchmarks/pgo-train.mjs` with it, and builds again with what was counted.
It takes about three minutes, and a hello world is 10 to 30% faster for it.

- It takes the options of `npm run build` (`--target ...`). The target must
  be one this machine can run, because the instrumented addon serves the
  training load here.
- It fails when the second build did not use the profile of the first,
  with the number of functions that were compiled without it. That happens
  when the two builds differ: fix what differs, do not ignore it.

If you add a way of serving a request (a protocol, a new path through the
server), add a step for it to `benchmarks/pgo-train.mjs`, so that the
released binaries are trained on it.

## Build for another target

```bash
npm run build -- --target x86_64-apple-darwin
```

## Related

- [How to run the framework test suites](./run-framework-suites.md).
- [How to benchmark](./benchmark.md).
- [Where the sources are](../explanation/architecture.md#where-the-code-is).
