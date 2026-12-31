# Frameworks on the compat layer

This folder holds what `npm run test:frameworks` runs: the test suites of
Express and Fastify, and checks for Next.js, `ws` and socket.io, on the
`node:http` compatibility layer (`compat/`) and both transports.

- [How to run the framework test suites](../docs/how-to/run-framework-suites.md):
  running them, reading the result, accepting a failure, changing a
  version.
- [The framework suites](../docs/reference/framework-suites.md): what each
  one runs, the fields of `known-failures.json`, the result files, the
  settings, the latest results.
- [Differences from `node:http`](../compat/README.md): the accepted
  differences that `known-failures.json` refers to.

| File                                                       | What it is                                   |
| ---------------------------------------------------------- | -------------------------------------------- |
| `run.mjs`                                                  | The runner (`npm run test:frameworks`)       |
| `express.mjs`, `fastify.mjs`, `next.mjs`, `websockets.mjs` | One framework each                           |
| `versions.json`                                            | The versions of Express and Fastify          |
| `known-failures.json`                                      | The tests that fail for an accepted reason   |
| `next-app/`, `next-checks.mjs`                             | The Next.js application and its checks       |
| `websockets-app/`, `websockets-checks.mjs`                 | The `ws` and socket.io server and its checks |
| `lib/`                                                     | What the runners share                       |
