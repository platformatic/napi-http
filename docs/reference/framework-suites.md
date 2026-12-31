# The framework suites

`npm run test:frameworks` (`frameworks/run.mjs`) runs frameworks on the
`node:http` compatibility layer, through the preload `compat/register.js`,
on both transports. For how to use it, see
[How to run the framework test suites](../how-to/run-framework-suites.md).

## Command

```
npm run test:frameworks -- [framework] [--transport thread|local|thread,local]
```

`framework` is `express`, `fastify`, `next` or `websockets`; all of them
when it is left out. `--transport` defaults to both.

## What is run

| Framework    | What                                                                                                                                               | Reference                                               |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------- |
| `express`    | Its own test suite (mocha), from the repository at the commit in `versions.json`                                                                   | The same suite on plain Node.js                         |
| `fastify`    | Its own test suite (`node:test`), one process per file, at the tag in `versions.json`                                                              | Files with unlisted failures run again on plain Node.js |
| `next`       | The application in `next-app/`, with `next start` and `next dev`; `next-checks.mjs` sends the same requests to each server                         | The answers of the same application on plain Node.js    |
| `websockets` | The server in `websockets-app/`: `ws` and socket.io on one `node:http` server; `websockets-checks.mjs` drives the same clients against each server | What the clients saw on plain Node.js                   |

The Next.js application uses the App Router, the Pages Router, `proxy.js`,
a server action, the image optimizer and static files. Each check compares
the status, the headers (except `Date`) and a hash of the body. With `next
dev`, one check opens the hot-reload WebSocket. A `Content-Length` where
`node:http` sends `Transfer-Encoding: chunked`
([difference A2](../../compat/README.md#a2-content-length-instead-of-chunked))
is not counted as a failure; the run prints how many checks show it.

The WebSocket checks cover the `ws` handshake byte for byte, subprotocols,
text and binary messages up to 8 MB, 2,000 messages in order, ping, both
closing handshakes, 20 connections at once, an upgrade refused with a raw
response, and an upgrade nobody takes. For socket.io they cover the
WebSocket transport, long polling, the upgrade from one to the other,
rooms, and a disconnect by the server.

## When a run is green

Both hold:

- Every failure is in `known-failures.json`, or fails on plain Node.js too.
- Every test in `known-failures.json` still fails.

## `known-failures.json`

One entry per test that fails for an accepted reason.

| Field         | Type              | Meaning                                                                                                                                                                  |
| ------------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `test`        | string            | The name the run prints                                                                                                                                                  |
| `transports`  | array, optional   | `["local"]` or `["thread"]`. Left out: the test fails on both                                                                                                            |
| `plan`        | string            | The accepted difference of [`compat/README.md`](../../compat/README.md) that explains it (`A1`, ...)                                                                     |
| `why`         | string            | One line                                                                                                                                                                 |
| `flaky`       | boolean, optional | `true` for a test that fails some of the time: such an entry may pass                                                                                                    |
| `when`        | string, optional  | `"localhost-dual"` or `"localhost-ipv6-first"`: the entry counts only where the machine resolves `localhost` that way. The run prints which conditions hold at its start |
| `giveUpAfter` | number, optional  | On the `(did not end)` entry of a Fastify test file that is known to hang: milliseconds after which the runner stops that file                                           |

About `when`: GitHub's runners resolve `localhost` to `::1` and
`127.0.0.1`, many Linux machines to `127.0.0.1` alone. Fastify then listens
on two addresses or on one, and some of its tests only run with two.

## Result files

Each run writes to `target/frameworks/results/`. CI uploads the directory
as an artifact of the job.

| File                                    | Content                                 |
| --------------------------------------- | --------------------------------------- |
| `<framework>-<transport>.failures.json` | Every failure with its message          |
| `express-<transport>.json`              | mocha's full report                     |
| `next.json`                             | What each server answered to each check |
| `websockets.json`                       | What the clients saw on each server     |

## Settings

| Variable                   | Default             | Meaning                                                                                   |
| -------------------------- | ------------------- | ----------------------------------------------------------------------------------------- |
| `FRAMEWORKS_DIR`           | `target/frameworks` | Where clones, installs and results go                                                     |
| `FRAMEWORKS_JOBS`          | up to 4             | Fastify test files run at the same time                                                   |
| `FRAMEWORKS_FILE_TIMEOUT`  | `120000`            | Milliseconds before a Fastify test file is stopped                                        |
| `FRAMEWORKS_SUITE_TIMEOUT` | `600000`            | Milliseconds for the Express suite, and for the Next.js or WebSocket checks of one server |

`FRAMEWORKS_DIR` must not sit under a directory whose name starts with a
dot: Express's `sendFile` answers 404 for such paths.

## Results on 2026-12-30

Node.js 24.18 on Linux, both transports:

| What runs                  | Result                                                                                |
| -------------------------- | ------------------------------------------------------------------------------------- |
| Express suite              | 1,290 of 1,290 pass                                                                   |
| Fastify suite              | 2,354 pass; 3 fail for accepted differences (A1, A4, A5); 3 fail on plain Node.js too |
| Next.js, `start` and `dev` | 59 of 59 checks match plain Node.js                                                   |
| `ws` and socket.io         | 18 of 18 checks match plain Node.js                                                   |

The versions are those of `frameworks/versions.json`,
`frameworks/next-app/package.json` and
`frameworks/websockets-app/package.json`. Where `localhost` resolves to
`::1` first, five more entries of `known-failures.json` apply, all of them
A3.
