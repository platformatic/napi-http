# Security Policy

This document describes how vulnerabilities in napi-http are reported and
handled. It follows the
[security policy of the Platformatic project](https://github.com/platformatic/platformatic/blob/main/SECURITY.md).

## Reporting a vulnerability

Report a vulnerability privately, through GitHub Security Advisories:

**<https://github.com/platformatic/napi-http/security/advisories/new>**

Do not open a public issue, a pull request or a discussion for it, and do
not disclose it elsewhere before a fix is released.

A useful report has:

- the version of napi-http, of Node.js and the platform,
- the transport (`local` or `thread`), the protocol (HTTP/1.1, HTTP/2,
  HTTP/3) and whether the server is the plain one (`napi-http`) or the
  `node:http` compatibility layer (`napi-http/compat`),
- what an attacker needs (a network connection, a valid certificate, a
  particular option of the server),
- a way to reproduce it: the bytes to send, or a script.

Please follow these rules:

- Report actual vulnerabilities only. Reports on GitHub are tracked by third
  parties (Snyk, `npm audit`), so an "informative" report that is not a
  vulnerability causes work for every user of the package.
- Do not assign or request a CVE yourself. The Platformatic Security Team
  assigns it.
- Do not demonstrate a vulnerability of the CI or of the release process
  with a pull request to this repository. Reproduce it in a repository of
  your own that is configured the same way.

Reports made outside this process are not supported.

## What to expect

| Step        | Delay               | What happens                                                                                                                                |
| ----------- | ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| Triage      | 4 business days     | A member of the security team answers: accepted, rejected, or more information needed.                                                      |
| Correction  | 90 days from triage | A member of the team develops and tests a fix, with the reporter's help where possible.                                                     |
| Publication | 90 days from triage | The advisory is published with the fixed version. More time can be agreed between the team and the reporter while a fix is being worked on. |

Severity is assessed with [CVSS v3](https://www.first.org/cvss/user-guide).
A report is never triaged by the person who made it.

## Supported versions

Security fixes are released for the latest published version of the
`napi-http` package.

## Threat model

napi-http's threat model extends the
[Node.js security policy](https://github.com/nodejs/node/blob/main/SECURITY.md).

**Trusted:**

- The application: request handlers, the options given to `createServer()`,
  what a handler writes to a response, and the modules the application
  loads.
- Configuration, environment variables (`NAPI_HTTP_TRANSPORT`,
  `NAPI_HTTP_COMPAT_CLASSES`), the private key and the certificate given
  to a server.
- The operating system, the Node.js runtime, and the environment the
  package was built in.

**Untrusted:**

- Everything a server receives from the network: TCP and UDP traffic, TLS
  and QUIC handshakes, HTTP/1.1, HTTP/2 and HTTP/3 requests (request line,
  headers, bodies, trailers, frames), and what a client sends before and
  during an upgrade or a `CONNECT`.
- For the clients (the undici `Agent` of `napi-http/agent.js` and the
  HTTP/3 client of `napi-http/http3.js`): everything the server they
  connect to sends back.

### What is a vulnerability

With untrusted input as the only means:

- memory unsafety in the native addon (out-of-bounds access, use after free,
  data race), or a crash or abort of the process;
- a request that a server and a proxy in front of it can read differently
  because of how napi-http parses it (request smuggling), or a response that
  is delivered to another request, connection or stream than its own;
- getting around a documented limit or timeout (`maxHeaderSize`,
  `maxBodyBytes`, `headersTimeoutMs`, `requestTimeoutMs`, and the
  `node:http` options the compatibility layer honours);
- memory or CPU use that grows without bound on a server with its default
  options;
- a TLS or QUIC connection that is accepted or trusted when it should not be
  (for the clients: a certificate that does not verify, with
  `rejectUnauthorized` left at its default);
- a behaviour of `napi-http/compat` that is less safe than `node:http`'s for
  the same application and the same input, and is not listed in
  [compat/README.md](./compat/README.md).

### What is not a vulnerability

- Anything that needs the application to be malicious or to pass untrusted
  data where the API expects trusted data. For instance, an application that
  copies a request's input into a response header name is responsible for
  what it copies.
- Resource use that follows from an option the application set: a timeout or
  limit set to 0, `rejectUnauthorized: false`. A request body has no size
  limit by default (`maxBodyBytes: 0`): the body is handed to the handler as
  it arrives and is not kept by the server, and what the handler keeps is
  the application's choice.
- The differences from `node:http` that
  [compat/README.md](./compat/README.md) documents as accepted.
- Bugs that need a prototype that was already polluted by other code in the
  process. Code of napi-http that _causes_ prototype pollution from
  untrusted input is a vulnerability.
- The benchmarks, the examples, the framework test harness (`frameworks/`)
  and the development scripts, unless the issue affects the published
  package or its release process.

## The security team

The Platformatic Security Team handles the reports for this repository. Its
members and their obligations are listed in the
[security policy of the Platformatic project](https://github.com/platformatic/platformatic/blob/main/SECURITY.md#the-platformatic-security-team).
