# Frameworks on the compat layer

Runs Express, Fastify and Next.js on the `node:http` compat layer (`compat/`), through the preload `compat/register.js`, on both transports (`thread` and `local`).

```bash
npm run build                 # the addon must be built
npm run test:frameworks       # everything, both transports

npm run test:frameworks -- express
npm run test:frameworks -- fastify --transport local
npm run test:frameworks -- next --transport thread,local
```

The first run fetches the frameworks into `target/frameworks/` and installs their dependencies; later runs reuse them. Expect about 20 seconds for Express, 40 seconds for Next.js, and a minute or two per transport for Fastify.

CI runs the same command in the `test-frameworks` job, once per framework.

## What is run

| Framework | What                                                                                                                       | Reference                                               |
| --------- | -------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------- |
| Express   | Its own test suite (mocha), from the repository at the commit in `versions.json`                                           | The same suite on plain Node.js                         |
| Fastify   | Its own test suite (`node:test`), one process per file, at the tag in `versions.json`                                      | Files with unlisted failures run again on plain Node.js |
| Next.js   | The application in `next-app/`, with `next start` and `next dev`; `next-checks.mjs` sends the same requests to each server | The answers of the same application on plain Node.js    |

The Next.js application uses the App Router, the Pages Router, `proxy.js`, a server action, the image optimizer and static files. Each check compares the status, the headers (except `Date`) and a hash of the body.

## When a run is green

`known-failures.json` lists the tests that fail today, each with the item of [`COMPAT_PLAN.md`](../COMPAT_PLAN.md) that fixes it. A run is green when both hold:

- Every failure is on the list, or fails on plain Node.js too.
- Every test on the list still fails.

So a new failure turns the run red, and so does a fix that leaves its entry on the list. The table at the end of a run has one row per framework and transport:

- **known**: failures on the list.
- **upstream**: failures that plain Node.js has too (the suite and this version of Node.js disagree).
- **new**: failures nobody listed. These are regressions.
- **now passing**: entries of the list that pass. Remove them.

An entry looks like this:

```json
{ "test": "the name the run prints", "transports": ["local"], "plan": "C7", "why": "one line" }
```

Leave `transports` out when the test fails on both. Two more fields exist:

- `"flaky": true`, only for a test that fails some of the time. Such an entry may pass.
- `"when": "localhost-dual"` or `"when": "localhost-ipv6-first"`, for a failure that depends on how the machine resolves `localhost`. GitHub's runners resolve it to `::1` and `127.0.0.1`, many Linux machines to `127.0.0.1` alone; Fastify then listens on two addresses or on one, and some of its tests only run with two. The entry counts only where the condition holds. The run prints which ones hold at its start.
- `"giveUpAfter": 30000`, on the `(did not end)` entry of a Fastify test file that is known to hang. The runner stops that file after this many milliseconds, not after the full time limit.

One difference is accepted and not counted as a failure in the Next.js checks: a `Content-Length` where `node:http` sends `Transfer-Encoding: chunked`. The run prints how many checks show it.

## Results

Each run writes to `target/frameworks/results/`:

- `<framework>-<transport>.failures.json`: every failure with its message.
- `express-<transport>.json`: mocha's full report.
- `next.json`: what each server answered to each check.

CI uploads this directory as an artifact of the job.

## Changing a version

- Express and Fastify: edit `versions.json` (a tag or a full commit hash).
- Next.js: edit `next-app/package.json`.

Then run the framework and update `known-failures.json` to match what you see.

## Settings

| Variable                   | Default             | Meaning                                                                      |
| -------------------------- | ------------------- | ---------------------------------------------------------------------------- |
| `FRAMEWORKS_DIR`           | `target/frameworks` | Where clones, installs and results go                                        |
| `FRAMEWORKS_JOBS`          | up to 4             | Fastify test files run at the same time                                      |
| `FRAMEWORKS_FILE_TIMEOUT`  | `120000`            | Milliseconds before a Fastify test file is stopped                           |
| `FRAMEWORKS_SUITE_TIMEOUT` | `600000`            | Milliseconds for the Express suite, and for the Next.js checks of one server |

`FRAMEWORKS_DIR` must not sit under a directory whose name starts with a dot: Express's `sendFile` answers 404 for such paths.

Fastify runs with `NAPI_HTTP_COMPAT_CLASSES=0`, because its `inject()` needs node's own response class (plan item C8).
