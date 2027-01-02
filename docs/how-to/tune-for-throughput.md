# How to get the most throughput

This guide lists what to do in an application so that napi-http serves it
as fast as it can. It assumes a working server and a way to measure it (see
[How to benchmark](./benchmark.md)).

1. **Use the plain server where you can.** `createServer` of `napi-http` is
   the fastest. The compatibility layer costs some throughput for the whole
   `node:http` API; frameworks need it.

2. **Answer in one go.** `res.end(body)` with the whole body leaves as one
   write with a `Content-Length`. A response written in parts costs a
   channel per request.

3. **Set headers the same way every time.** Use `setHeader()` with the same
   spelling of the name on every response: names and values that repeat are
   recognised and not encoded again.

4. **Do not wait for `'end'` on requests without a body.** A `GET` or a
   `HEAD` costs no body event at all if the handler answers at once.

5. **Stay on the local transport** on Linux and macOS, and scale with
   worker threads or processes (see
   [How to use more than one core](./use-more-cores.md)). On
   the thread transport, raise `shards` only on machines with more than
   about four cores.

6. **Keep `collectStats` off** in production. It is for looking at the
   batching, with `server.getStatsSummary()`.

7. **Offer HTTP/3 for the clients it helps**, not for speed on a good
   network: QUIC runs in user space and encrypts every packet, so a request
   costs more CPU than over TCP.

## Related

- [Where the speed comes from](../explanation/performance.md).
