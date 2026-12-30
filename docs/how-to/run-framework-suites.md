# How to run the framework test suites

This guide shows how to run the test suites of Express and Fastify, and the
checks for Next.js, `ws` and socket.io, against the `node:http`
compatibility layer, and what to do with the result. It assumes a checkout
that is built (see [How to build from source](./build-from-source.md)).

## Run them

```bash
npm run test:frameworks                                   # everything, both transports

npm run test:frameworks -- express
npm run test:frameworks -- fastify --transport local
npm run test:frameworks -- next --transport thread,local
npm run test:frameworks -- websockets
```

The first run fetches the frameworks into `target/frameworks/` and installs
their dependencies; later runs reuse them. Expect about 20 seconds for
Express, 40 seconds for Next.js, 10 seconds for the WebSocket checks, and a
minute or two per transport for Fastify.

CI runs the same command in the `test-frameworks` job, once per framework.

## Read the result

The table at the end of a run has one row per framework and transport. The
run is green when the **new** and **now passing** columns are zero.

| Column      | Meaning                                             | What to do                                              |
| ----------- | --------------------------------------------------- | ------------------------------------------------------- |
| known       | Failures listed in `frameworks/known-failures.json` | Nothing                                                 |
| upstream    | Failures that plain Node.js has too                 | Nothing: the suite and this version of Node.js disagree |
| new         | Failures nobody listed                              | A regression: fix it                                    |
| now passing | Entries of the list that pass                       | Remove them from the list                               |

The failures and their messages are in
`target/frameworks/results/<framework>-<transport>.failures.json`.

## When a test fails for a reason you accept

1. Describe the difference in [`compat/README.md`](../../compat/README.md),
   under a new number (`A9`, ...).
2. Add an entry to `frameworks/known-failures.json` that names it:

   ```json
   { "test": "the name the run prints", "transports": ["local"], "plan": "A9", "why": "one line" }
   ```

3. Run the framework again: the failure is now in the **known** column.

## Change the version of a framework

1. Edit the version:
   - Express and Fastify: `frameworks/versions.json` (a tag or a full commit
     hash).
   - Next.js: `frameworks/next-app/package.json`.
   - `ws` and socket.io: `frameworks/websockets-app/package.json`.
2. Run that framework.
3. Update `frameworks/known-failures.json` to match what you see.

## Related

- [The framework suites](../reference/framework-suites.md) in the
  reference: what each one runs, the fields of an entry, the settings.
- [Why the differences are a list](../explanation/servers-and-transports.md#how-close-the-compatibility-layer-is).
