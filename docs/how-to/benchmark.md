# How to benchmark

This guide shows how to measure a napi-http server so that the numbers say
something about the server. It assumes Linux, a checkout that is built (see
[How to build from source](./build-from-source.md)), and
[`wrk`](https://github.com/wg/wrk) and `taskset`.

## Steps

1. **Build what you want to measure.** `npm run build:pgo` for numbers that
   compare with the released binaries, `npm run build` otherwise. Never a
   debug build.

2. **Pin the server and the client to different cores.** On a machine with
   hyper-threading, leave the sibling of the server's core idle.

   ```bash
   taskset -c 0 node examples/hello.js &
   taskset -c 1-3 wrk -t3 -c64 -d10s http://127.0.0.1:3000/
   ```

3. **Use a client that is faster than the server.** `wrk` and `oha` are.
   One `autocannon` process tops out near 50,000 requests per second and
   then measures itself.

4. **Warm up, then measure, and repeat.** Run a few seconds before the run
   you keep. Alternate the servers you compare (A, B, A, B) and take the
   median of several runs: on a machine that does anything else, two runs of
   the same server differ by 5 to 10%.

5. **Measure the shape you care about.** One connection, a few, and
   hundreds behave differently: with few connections every request is a
   turn of the event loop, with many they arrive in batches.

## The scripts of the repository

| Script                                                                                       | What it compares                                                                |
| -------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------- |
| `npm run bench` (`benchmarks/compare-wrk.sh`)                                                | A hello world on `node:http` and on napi-http, with `wrk`; it fails under 2x    |
| `npm run bench:frameworks` (`benchmarks/frameworks.sh [rounds] [server-cpus] [client-cpus]`) | Express and Fastify on `node:http` and on the compat layer, both transports     |
| `benchmarks/local-vs-batched.mjs`                                                            | One server, chosen with `IMPL` and `HANDLER`, to put under a client of your own |

## Related

- [The measurement log](../../benchmarks/README.md): every result so far,
  with its date and its method.
- [Where the speed comes from](../explanation/performance.md).
