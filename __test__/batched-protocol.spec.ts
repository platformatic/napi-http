import { test } from 'node:test'
import assert from 'node:assert'
import { createRequire } from 'node:module'
import { connect } from 'node:net'
import { once } from 'node:events'

const require = createRequire(import.meta.url)
const { HeaderParser, BodyParser, serializeResponseHeaders, serializeResponseBodies } = require('../lib/batched.js')

// The LocalEventLoop transports are Unix-only
const local = process.platform !== 'win32'
const impls = {
  exchange: require('../lib/batched.js').createServer,
  ...(local ? { 'local batched': require('../lib/local-batched.js').createLocalBatchedServer } : {}),
}

// An id past 32 bits, as BigInt writes it
const BIG_ID = 2 ** 40 + 5
function idBytes(id) {
  const bytes = Buffer.alloc(8)
  bytes.writeBigUInt64LE(BigInt(id))
  return bytes
}

test('request ids past 32 bits survive the request parsers', () => {
  const head = Buffer.concat([
    idBytes(BIG_ID),
    Buffer.from([0]), // flags
    Buffer.from([3]),
    Buffer.from('GET'),
    Buffer.from([1, 0]),
    Buffer.from('/'),
    Buffer.from([1, 0]), // one header
    Buffer.from([4]),
    Buffer.from('host'),
    Buffer.from([1, 0]),
    Buffer.from('h'),
  ])
  const events = new HeaderParser().parse(Buffer.concat([head, head.subarray(0, 0)]))
  assert.strictEqual(events.length, 1)
  assert.strictEqual(events[0].requestId, BIG_ID)
  assert.strictEqual(events[0].method, 'GET')
  assert.deepStrictEqual(events[0].rawHeaders, ['host', 'h'])

  const body = Buffer.concat([idBytes(BIG_ID), Buffer.from([2, 0, 0, 0]), Buffer.from('ab')])
  const bodies = new BodyParser().parse(body)
  assert.strictEqual(bodies.length, 1)
  assert.strictEqual(bodies[0].requestId, BIG_ID)
  assert.strictEqual(Buffer.from(bodies[0].data).toString(), 'ab')
})

test('request ids past 32 bits survive the response serializers', () => {
  for (const id of [1, 2 ** 32 - 1, 2 ** 32, BIG_ID, Number.MAX_SAFE_INTEGER]) {
    const heads = serializeResponseHeaders([{ requestId: id, statusCode: 204, headers: {} }])
    assert.deepStrictEqual(heads.subarray(0, 8), idBytes(id), `head of ${id}`)
    assert.strictEqual(heads.readUInt16LE(8), 204)

    const bodies = serializeResponseBodies([
      { requestId: id, len: 2, data: Buffer.from('ok') },
      { requestId: id, len: 0 },
    ])
    assert.deepStrictEqual(bodies.subarray(0, 8), idBytes(id), `body of ${id}`)
    assert.deepStrictEqual(bodies.subarray(14, 22), idBytes(id), `end of ${id}`)

    // BigInt ids are written the same
    const big = serializeResponseHeaders([{ requestId: BigInt(id), statusCode: 204, headers: {} }])
    assert.deepStrictEqual(Buffer.from(big), Buffer.from(heads))
  }
})

// Reads serialized response heads back: [{ requestId, statusCode, headers: [[name, value], ...] }]
function readHeads(buffer) {
  const heads = []
  let offset = 0
  while (offset < buffer.length) {
    const requestId = Number(buffer.readBigUInt64LE(offset))
    const statusCode = buffer.readUInt16LE(offset + 8)
    const count = buffer.readUInt16LE(offset + 10)
    offset += 12
    const headers = []
    for (let i = 0; i < count; i++) {
      const nameLength = buffer.readUInt16LE(offset)
      const name = buffer.toString('utf8', offset + 2, offset + 2 + nameLength)
      offset += 2 + nameLength
      const valueLength = buffer.readUInt32LE(offset)
      headers.push([name, buffer.toString('utf8', offset + 4, offset + 4 + valueLength)])
      offset += 4 + valueLength
    }
    heads.push({ requestId, statusCode, headers })
  }
  return heads
}

// Reads serialized response bodies back: [[requestId, len, data as utf8], ...]
function readBodies(buffer) {
  const bodies = []
  let offset = 0
  while (offset < buffer.length) {
    const requestId = Number(buffer.readBigUInt64LE(offset))
    const len = buffer.readUInt32LE(offset + 8)
    offset += 12
    const data = len > 0 && len < 0xfffffff0 ? buffer.toString('utf8', offset, offset + len) : ''
    if (len < 0xfffffff0) offset += len
    bodies.push([requestId, len, data])
  }
  return bodies
}

test('response heads serialize names and values of any length and alphabet', () => {
  const long = 'v'.repeat(300)
  const events = [
    { requestId: 1, statusCode: 200, headers: { 'content-type': 'text/plain', 'x-custom': 'value' } },
    { requestId: 2, statusCode: 404, headers: {} },
    {
      requestId: 3,
      statusCode: 201,
      headers: {
        'x-long': long,
        'x-accent': 'café',
        'x-wide': '日本語 €',
        'x-number': 42,
        'x-empty': '',
        ['x-' + 'n'.repeat(100)]: 'long name',
      },
    },
    // Flat [name, value, ...] pairs, as node:http compat queues them
    { requestId: 4, statusCode: 200, headers: ['Content-Length', '2', 'X-Flat', 'yes'] },
  ]
  const expected = [
    {
      requestId: 1,
      statusCode: 200,
      headers: [
        ['content-type', 'text/plain'],
        ['x-custom', 'value'],
      ],
    },
    { requestId: 2, statusCode: 404, headers: [] },
    {
      requestId: 3,
      statusCode: 201,
      headers: [
        ['x-long', long],
        ['x-accent', 'café'],
        ['x-wide', '日本語 €'],
        ['x-number', '42'],
        ['x-empty', ''],
        ['x-' + 'n'.repeat(100), 'long name'],
      ],
    },
    {
      requestId: 4,
      statusCode: 200,
      headers: [
        ['Content-Length', '2'],
        ['X-Flat', 'yes'],
      ],
    },
  ]
  assert.deepStrictEqual(readHeads(serializeResponseHeaders(events)), expected)
  // Into a buffer that is given, big enough or not
  for (const size of [0, 16, 100, 64 * 1024]) {
    const target = Buffer.alloc(size, 0xee)
    assert.deepStrictEqual(readHeads(serializeResponseHeaders(events, target)), expected, `target of ${size}`)
  }
})

test('flat header lists serialize as latin1 or UTF-8, whatever was serialized before', () => {
  // The bytes of every [name, value] of the heads in `buffer`
  function pairs(buffer) {
    const found = []
    let offset = 0
    while (offset < buffer.length) {
      offset += 10
      const count = buffer.readUInt16LE(offset)
      offset += 2
      for (let i = 0; i < count; i++) {
        const nameLength = buffer.readUInt16LE(offset)
        const name = Buffer.from(buffer.subarray(offset + 2, offset + 2 + nameLength))
        offset += 2 + nameLength
        const valueLength = buffer.readUInt32LE(offset)
        found.push([name, Buffer.from(buffer.subarray(offset + 4, offset + 4 + valueLength))])
        offset += 4 + valueLength
      }
    }
    return found
  }

  const strings = []
  // Every length around what is remembered, in ASCII and not
  for (let length = 0; length <= 70; length++) {
    strings.push('a'.repeat(length))
    strings.push(('x-' + length + '-').padEnd(length, 'z').slice(0, length))
    if (length > 0) strings.push('é'.repeat(length), 'a'.repeat(length - 1) + 'ÿ', 'ÿ' + 'a'.repeat(length - 1))
  }
  strings.push('Content-Type', 'text/plain', 'Content-Length', '11', 'keep-alive', 'Tue, 01 Dec 2026 10:00:00 GMT')

  // The strings as values, and the short ones as names too. Each kind
  // after the other, several times: what one left behind is not what the
  // other writes.
  for (let round = 0; round < 3; round++) {
    for (const utf8 of [false, true, false]) {
      const encoding = utf8 ? 'utf8' : 'latin1'
      const events = strings.map((string, i) => ({
        requestId: i + 1,
        statusCode: 200,
        headers: ['x-name', string, string.length > 0 && string.length < 60 ? string : 'x-other', 'value'],
        utf8,
      }))
      const found = pairs(serializeResponseHeaders(events, Buffer.alloc(64, 0xee)))
      assert.strictEqual(found.length, strings.length * 2)
      for (let i = 0; i < strings.length; i++) {
        const string = strings[i]
        assert.deepStrictEqual(
          found[i * 2][1],
          Buffer.from(string, encoding),
          `${encoding} value ${JSON.stringify(string)}`,
        )
        const name = string.length > 0 && string.length < 60 ? string : 'x-other'
        assert.deepStrictEqual(
          found[i * 2 + 1][0],
          Buffer.from(name, encoding),
          `${encoding} name ${JSON.stringify(name)}`,
        )
      }
      // One by one too: each head ends where the buffer does
      for (const event of events) {
        const [[, value], [name]] = pairs(serializeResponseHeaders([event]))
        assert.deepStrictEqual(value, Buffer.from(event.headers[1], encoding))
        assert.deepStrictEqual(name, Buffer.from(event.headers[2], encoding))
      }
    }
  }
})

test('response bodies serialize strings like the buffers they would make', () => {
  const texts = ['Hello World', 'café', '日本語 €', 'x'.repeat(100), 'é'.repeat(100), '\ud83d\ude00 emoji', 'a']
  const asStrings = []
  const asBuffers = []
  let id = 1
  for (const text of texts) {
    asStrings.push({ requestId: id, len: text.length, data: text }, { requestId: id, len: 0 })
    const bytes = Buffer.from(text)
    asBuffers.push({ requestId: id, len: bytes.length, data: bytes }, { requestId: id, len: 0 })
    id++
  }
  // Markers pass through next to them
  for (const events of [asStrings, asBuffers]) {
    events.push({ requestId: id, len: 0xffffffff, data: null }, { requestId: id, len: 0 })
  }

  const fromBuffers = Buffer.from(serializeResponseBodies(asBuffers))
  assert.deepStrictEqual(Buffer.from(serializeResponseBodies(asStrings)), fromBuffers)
  for (const size of [0, 16, 200, 64 * 1024]) {
    const target = Buffer.alloc(size, 0xee)
    assert.deepStrictEqual(Buffer.from(serializeResponseBodies(asStrings, target)), fromBuffers, `target of ${size}`)
  }
  assert.deepStrictEqual(
    readBodies(fromBuffers)
      .filter(([, len]) => len > 0 && len < 0xfffffff0)
      .map(([, , data]) => data),
    texts,
  )
})

// A request head with one header, as the transports serialize it
function headWith(value) {
  const length = Buffer.alloc(2)
  length.writeUInt16LE(value.length)
  return Buffer.concat([
    idBytes(1),
    Buffer.from([0, 3]),
    Buffer.from('GET'),
    Buffer.from([1, 0]),
    Buffer.from('/'),
    Buffer.from([1, 0]),
    Buffer.from([6]),
    Buffer.from('x-test'),
    length,
    value,
  ])
}

test('header values decode as UTF-8, whatever was decoded before them', () => {
  const parser = new HeaderParser()
  const values = [
    Buffer.from('cafes'),
    Buffer.from('café'), // 5 bytes too
    Buffer.from('cafes'),
    Buffer.from('café'),
    Buffer.from([0x61, 0xff, 0x62]), // not UTF-8
    Buffer.from('axb'),
    Buffer.from([0x61, 0xff, 0x62]),
    Buffer.from('é'.repeat(40)), // 80 bytes
    Buffer.from('e'.repeat(64)),
    Buffer.from('e'.repeat(63) + 'f'),
    Buffer.from('e'.repeat(64)),
    Buffer.alloc(0),
  ]
  for (const value of values) {
    const [event] = parser.parse(headWith(value))
    assert.deepStrictEqual(event.rawHeaders, ['x-test', value.toString('utf8')])
  }
  // Several heads in one batch
  const events = parser.parse(Buffer.concat(values.map(headWith)))
  assert.deepStrictEqual(
    events.map((event) => event.rawHeaders[1]),
    values.map((value) => value.toString('utf8')),
  )
})

// A request head whose method, url, header name and header value are the
// given bytes
function headOf(method, url, name, value) {
  const u16 = (n) => {
    const bytes = Buffer.alloc(2)
    bytes.writeUInt16LE(n)
    return bytes
  }
  return Buffer.concat([
    idBytes(1),
    Buffer.from([0, method.length]),
    method,
    u16(url.length),
    url,
    u16(1),
    Buffer.from([name.length]),
    name,
    u16(value.length),
    value,
  ])
}

function fieldsOf(event) {
  return [event.method, event.url, event.rawHeaders[0], event.rawHeaders[1]]
}

// Strings of each length that differ in one byte only, at every position
function* alikeStrings(maxLength) {
  for (let length = 1; length <= maxLength; length++) {
    yield Buffer.alloc(length, 0x61)
    for (let at = 0; at < length; at++) {
      const bytes = Buffer.alloc(length, 0x61)
      bytes[at] = 0x62
      yield bytes
    }
  }
}

test('fields of a request head that differ in one byte decode apart', () => {
  const parser = new HeaderParser()
  let previous = Buffer.from('a')
  for (const bytes of alikeStrings(70)) {
    const text = bytes.toString()
    // Each field after the one it is most alike, then again
    const heads = [
      headOf(bytes, previous, bytes, previous),
      headOf(previous, bytes, previous, bytes),
      headOf(bytes, bytes, bytes, bytes),
    ]
    const before = previous.toString()
    const expected = [
      [text, before, text, before],
      [before, text, before, text],
      [text, text, text, text],
    ]
    assert.deepStrictEqual(
      heads.map((head) => fieldsOf(parser.parse(head)[0])),
      expected,
    )
    // All in one batch
    assert.deepStrictEqual(parser.parse(Buffer.concat(heads)).map(fieldsOf), expected)
    previous = bytes
  }
})

test('fields of a request head decode like toString(), whatever their bytes', () => {
  const parser = new HeaderParser()
  // Deterministic pseudo-random bytes
  let seed = 12345
  const random = (n) => {
    seed = (Math.imul(seed, 1103515245) + 12345) & 0x7fffffff
    return seed % n
  }
  const alphabets = [
    [0x61, 0x62], // alike
    [0x61, 0xc3, 0xa9, 0xff, 0x80, 0xe2, 0x82, 0xac, 0xf0, 0x9f, 0x98, 0x80, 0x00], // UTF-8 pieces, valid or not
    Array.from({ length: 256 }, (_, i) => i),
  ]
  const fields = []
  for (let i = 0; i < 600; i++) {
    const alphabet = alphabets[i % alphabets.length]
    const bytes = Buffer.alloc(random(71))
    for (let j = 0; j < bytes.length; j++) bytes[j] = alphabet[random(alphabet.length)]
    fields.push(bytes)
  }
  for (let pass = 0; pass < 2; pass++) {
    for (let i = 0; i < fields.length; i++) {
      const [method, url, name, value] = [0, 1, 2, 3].map((k) => fields[(i + k * 7) % fields.length])
      const [event] = parser.parse(headOf(method, url, name, value))
      assert.deepStrictEqual(fieldsOf(event), [method.toString(), url.toString(), name.toString(), value.toString()])
    }
  }
})

// A request head as the transports serialize it: `headers` are
// [name, value] pairs of strings or bytes
function requestHead(id, flags, method, url, headers) {
  const u16 = (n) => {
    const bytes = Buffer.alloc(2)
    bytes.writeUInt16LE(n)
    return bytes
  }
  const parts = [idBytes(id), Buffer.from([flags, Buffer.byteLength(method)]), Buffer.from(method)]
  parts.push(u16(Buffer.byteLength(url)), Buffer.from(url), u16(headers.length))
  for (const [name, value] of headers) {
    const bytes = Buffer.from(value)
    parts.push(Buffer.from([Buffer.byteLength(name)]), Buffer.from(name), u16(bytes.length), bytes)
  }
  return Buffer.concat(parts)
}

// What a parser makes of a head, through either of its interfaces
function parsedHeads(parser, buffer, sink) {
  if (!sink) return parser.parse(buffer)
  const events = []
  parser.parse(buffer, {
    _dispatchHeaderEvent(event) {
      events.push({ ...event })
    },
  })
  return events
}

const BROWSER = [
  ['host', 'example.com:3000'],
  ['connection', 'keep-alive'],
  ['accept', '*/*'],
  ['accept-encoding', 'gzip, deflate, br'],
  ['user-agent', 'a-client/1.2.3'],
]

for (const sink of [false, true]) {
  const how = sink ? 'dispatched' : 'returned'

  test(`request heads that repeat parse the same every time, into arrays of their own (${how})`, () => {
    const parser = new HeaderParser()
    const shapes = [
      ['GET', '/', []],
      ['GET', '/', [['host', '127.0.0.1:3000']]],
      ['GET', '/some/path?with=query', BROWSER],
      ['POST', '/', [['host', '127.0.0.1:3000']]],
      ['GET', '/', [['host', '127.0.0.1:3001']]],
      ['GET', '/', [['Host', '127.0.0.1:3000']]],
      // Twice the same name, and an empty value
      [
        'DELETE',
        '/a',
        [
          ['x-a', '1'],
          ['x-a', '2'],
          ['x-empty', ''],
        ],
      ],
      // A head larger than anything that is kept
      ['GET', '/' + 'p'.repeat(700), [['cookie', 'c'.repeat(900)], ...BROWSER]],
      // An Expect header, which the event says (hyper gives lower-case names)
      [
        'POST',
        '/upload',
        [
          ['host', '127.0.0.1:3000'],
          ['expect', '100-continue'],
        ],
      ],
      // Not one: same length, other names
      [
        'GET',
        '/',
        [
          ['accept', '*/*'],
          ['expecT', 'x'],
        ],
      ],
    ]
    const expected = ([method, url, headers], id, flags) => ({
      requestId: id,
      hasBody: (flags & 1) === 1,
      isH2: false,
      isH3: false,
      isHttp10: (flags & 4) === 4,
      session: 0,
      // The flags above bit 3, as they are
      special: flags >> 4,
      expects: headers.some(([name]) => name === 'expect'),
      method,
      url,
      rawHeaders: headers.flat(),
      sharedHeaders: false,
    })
    let id = 1
    const seen = []
    for (let round = 0; round < 6; round++) {
      // One at a time, with ids and flags of their own
      for (const shape of shapes) {
        const flags = [0, 1, 4, 5, 17][id % 5]
        const [event] = parsedHeads(parser, requestHead(id, flags, ...shape), sink)
        assert.deepStrictEqual(event, expected(shape, id, flags))
        seen.push(event)
        id++
      }
      // And all in one batch, each of them three times
      const batch = []
      const wanted = []
      for (const shape of [...shapes, ...shapes, ...shapes]) {
        batch.push(requestHead(id, 0, ...shape))
        wanted.push(expected(shape, id, 0))
        id++
      }
      const events = parsedHeads(parser, Buffer.concat(batch), sink)
      assert.deepStrictEqual(events, wanted)
      seen.push(...events)
    }
    // Nobody shares its headers: what a handler does to its own stays there
    const arrays = new Set(seen.map((event) => event.rawHeaders))
    assert.strictEqual(arrays.size, seen.length)
    for (const event of seen) {
      event.rawHeaders.push('x-mine', 'yes')
      event.rawHeaders[0] = 'changed'
    }
    for (const shape of shapes) {
      const [event] = parsedHeads(parser, requestHead(id, 0, ...shape), sink)
      assert.deepStrictEqual(event, expected(shape, id, 0))
      id++
    }
  })

  test(`request heads that differ in one byte parse apart, however often either was seen (${how})`, () => {
    const parser = new HeaderParser()
    const fields = (event) => [event.method, event.url, ...event.rawHeaders]
    for (const headers of [[['host', '127.0.0.1:3000']], BROWSER, []]) {
      const original = ['GET', '/some/path', ...headers.flat()]
      const build = (strings) => {
        const pairs = []
        for (let i = 2; i < strings.length; i += 2) pairs.push([strings[i], strings[i + 1]])
        return requestHead(7, 0, strings[0], strings[1], pairs)
      }
      for (let i = 0; i < 4; i++)
        assert.deepStrictEqual(fields(parsedHeads(parser, build(original), sink)[0]), original)
      // Every char of every string, changed alone
      for (let which = 0; which < original.length; which++) {
        for (let at = 0; at < original[which].length; at++) {
          const changed = original.slice()
          const string = changed[which]
          changed[which] = string.slice(0, at) + (string[at] === 'q' ? 'r' : 'q') + string.slice(at + 1)
          // In turns with the original, more often than anything waits to be kept
          for (let i = 0; i < 3; i++) {
            assert.deepStrictEqual(fields(parsedHeads(parser, build(changed), sink)[0]), changed)
            assert.deepStrictEqual(fields(parsedHeads(parser, build(original), sink)[0]), original)
          }
        }
      }
      // The same bytes, split elsewhere: one header in place of two, a
      // longer url and a shorter name
      const moved = [
        requestHead(7, 0, 'GET', '/ab', [['cd', 'ef']]),
        requestHead(7, 0, 'GET', '/a', [['bcd', 'ef']]),
        requestHead(7, 0, 'GET', '/ab', [['c', 'def']]),
      ]
      for (let i = 0; i < 4; i++) {
        assert.deepStrictEqual(
          moved.map((head) => fields(parsedHeads(parser, head, sink)[0])),
          [
            ['GET', '/ab', 'cd', 'ef'],
            ['GET', '/a', 'bcd', 'ef'],
            ['GET', '/ab', 'c', 'def'],
          ],
        )
      }
    }
  })

  test(`more repeating request heads than any table holds do not mix (${how})`, () => {
    const parser = new HeaderParser()
    const shapes = []
    // Urls of one length that differ at their start, their middle and their end
    for (let i = 0; i < 3000; i++) {
      const n = i.toString(36).padStart(3, '0')
      shapes.push([`/${n}/item/`, [['host', 'h']]], [`/item/${n}/`, [['host', 'h']]], [`/item/x/${n}`, [['host', 'h']]])
    }
    for (let round = 0; round < 3; round++) {
      for (let from = 0; from < shapes.length; from += 500) {
        const some = shapes.slice(from, from + 500)
        // Twice in a row, then in one batch
        for (const [url, headers] of some) {
          for (let i = 0; i < 2; i++) {
            const [event] = parsedHeads(parser, requestHead(1, 0, 'GET', url, headers), sink)
            assert.strictEqual(event.url, url)
            assert.deepStrictEqual(event.rawHeaders, ['host', 'h'])
          }
        }
        const events = parsedHeads(
          parser,
          Buffer.concat(some.map(([url, headers]) => requestHead(1, 0, 'GET', url, headers))),
          sink,
        )
        assert.deepStrictEqual(
          events.map((event) => event.url),
          some.map(([url]) => url),
        )
      }
    }
  })

  test(`a repeating request head parses the same wherever a read cuts it (${how})`, () => {
    const parser = new HeaderParser()
    const head = requestHead(3, 1, 'PUT', '/cut/here', BROWSER)
    const wanted = ['PUT', '/cut/here', ...BROWSER.flat()]
    for (let i = 0; i < 4; i++) parsedHeads(parser, head, sink)
    const two = Buffer.concat([head, head])
    for (let cut = 0; cut <= two.length; cut++) {
      // Buffers of their own: what is left of a read is kept as a view of it
      const events = [
        ...parsedHeads(parser, Buffer.from(two.subarray(0, cut)), sink),
        ...parsedHeads(parser, Buffer.from(two.subarray(cut)), sink),
      ]
      assert.strictEqual(events.length, 2, `cut at ${cut}`)
      for (const event of events) {
        assert.deepStrictEqual([event.method, event.url, ...event.rawHeaders], wanted, `cut at ${cut}`)
        assert.strictEqual(event.requestId, 3)
        assert.strictEqual(event.hasBody, true)
      }
    }
  })

  test(`repeating request heads decode their values as their parser does (${how})`, () => {
    const utf8 = new HeaderParser()
    const latin1 = new HeaderParser('latin1')
    const value = Buffer.from('café ünïcode')
    const head = requestHead(1, 0, 'GET', '/', [['x-name', value]])
    // Each parser after the other, on the same bytes
    for (let i = 0; i < 6; i++) {
      assert.deepStrictEqual(parsedHeads(utf8, head, sink)[0].rawHeaders, ['x-name', 'café ünïcode'])
      assert.deepStrictEqual(parsedHeads(latin1, head, sink)[0].rawHeaders, ['x-name', value.toString('latin1')])
    }
  })
}

test('a parser asked to share the headers of repeating heads says which ones it shares', () => {
  const parser = new HeaderParser()
  const head = requestHead(1, 0, 'GET', '/shared', BROWSER)
  const other = requestHead(1, 0, 'GET', '/shared', [['host', 'elsewhere']])
  const large = requestHead(1, 0, 'GET', '/shared', [['cookie', 'c'.repeat(900)]])
  const dispatched = (buffer, share) => {
    const events = []
    parser.parse(
      buffer,
      {
        _dispatchHeaderEvent(event) {
          events.push({ ...event })
        },
      },
      share,
    )
    return events
  }
  const seen = []
  for (let i = 0; i < 8; i++) {
    for (const [buffer, headers] of [
      [head, BROWSER.flat()],
      [other, ['host', 'elsewhere']],
      [large, ['cookie', 'c'.repeat(900)]],
    ]) {
      for (const events of [parser.parse(buffer, null, true), dispatched(buffer, true)]) {
        assert.deepStrictEqual(events[0].rawHeaders, headers)
        assert.strictEqual(typeof events[0].sharedHeaders, 'boolean')
        seen.push(events[0])
      }
    }
  }
  // Repeating heads end up shared, and a shared array is never one that
  // was given as its request's own
  const shared = new Set(seen.filter((event) => event.sharedHeaders).map((event) => event.rawHeaders))
  assert.ok(shared.size > 0)
  const owned = seen.filter((event) => !event.sharedHeaders).map((event) => event.rawHeaders)
  assert.strictEqual(new Set(owned).size, owned.length)
  for (const array of owned) assert.ok(!shared.has(array))
  // Without the asking, each request has its own, whatever was shared
  for (const events of [parser.parse(head), dispatched(head, false), parser.parse(head, null, false)]) {
    assert.strictEqual(events[0].sharedHeaders, false)
    assert.ok(!shared.has(events[0].rawHeaders))
    events[0].rawHeaders.length = 0
  }
  assert.deepStrictEqual(parser.parse(head, null, true)[0].rawHeaders, BROWSER.flat())
})

test('response strings that differ in one char serialize apart', () => {
  let previous = 'a'
  let id = 1
  for (const bytes of alikeStrings(70)) {
    const text = bytes.toString()
    const events = [
      { requestId: id, statusCode: 200, headers: { [text]: previous, ['x' + text]: text } },
      { requestId: id + 1, statusCode: 200, headers: { [previous]: text } },
    ]
    const expected = [
      {
        requestId: id,
        statusCode: 200,
        headers: [
          [text, previous],
          ['x' + text, text],
        ],
      },
      { requestId: id + 1, statusCode: 200, headers: [[previous, text]] },
    ]
    const heads = serializeResponseHeaders(events)
    assert.deepStrictEqual(readHeads(heads), expected)
    // Into targets that leave no room, or little, after the last byte
    for (const extra of [0, 1, 2, 3, 4, 500]) {
      const target = Buffer.alloc(heads.length * 3 + extra, 0xee)
      assert.deepStrictEqual(readHeads(serializeResponseHeaders(events, target)), expected)
    }

    const chunks = [text, previous, text]
    const bodies = chunks.map((data) => ({ requestId: id, len: data.length, data }))
    const fromBuffers = Buffer.from(
      serializeResponseBodies(chunks.map((data) => ({ requestId: id, len: data.length, data: Buffer.from(data) }))),
    )
    assert.deepStrictEqual(Buffer.from(serializeResponseBodies(bodies)), fromBuffers)
    for (const extra of [0, 1, 2, 3, 4, 500]) {
      const target = Buffer.alloc(fromBuffers.length * 3 + extra, 0xee)
      assert.deepStrictEqual(Buffer.from(serializeResponseBodies(bodies, target)), fromBuffers)
    }
    previous = text
    id += 2
  }
})

test('response strings serialize like Buffer.from(), whatever their chars', () => {
  let seed = 4242
  const random = (n) => {
    seed = (Math.imul(seed, 1103515245) + 12345) & 0x7fffffff
    return seed % n
  }
  const alphabets = ['ab', 'aé€\ud83d\ude00\ud800 b', 'abcdefghijklmnopqrstuvwxyz0123456789-/;= ']
  const strings = []
  for (let i = 0; i < 400; i++) {
    const alphabet = alphabets[i % alphabets.length]
    let string = ''
    const length = 1 + random(70)
    for (let j = 0; j < length; j++) string += alphabet[random(alphabet.length)]
    strings.push(string)
  }
  for (let pass = 0; pass < 2; pass++) {
    for (let i = 0; i < strings.length; i++) {
      // Not the same string object as the time before
      const value = (' ' + strings[i]).slice(1)
      const other = strings[(i + 13) % strings.length]
      const heads = serializeResponseHeaders([
        { requestId: 1, statusCode: 200, headers: { 'x-a': value, 'x-b': other } },
      ])
      assert.deepStrictEqual(readHeads(heads), [
        {
          requestId: 1,
          statusCode: 200,
          headers: [
            ['x-a', Buffer.from(value).toString()],
            ['x-b', Buffer.from(other).toString()],
          ],
        },
      ])
      const bodies = serializeResponseBodies([
        { requestId: 1, len: value.length, data: value },
        { requestId: 1, len: other.length, data: other },
      ])
      const expected = [Buffer.from(value), Buffer.from(other)].map((bytes) => [1, bytes.length, bytes.toString()])
      assert.deepStrictEqual(readBodies(Buffer.from(bodies)), expected)
    }
  }
})

for (const [name, createServer] of Object.entries(impls)) {
  async function start(t, handler) {
    const server = createServer(handler)
    await server.listen(0, '127.0.0.1')
    t.after(() => server.close())
    return `http://127.0.0.1:${server.address().port}`
  }

  // What a handler sees for a header value sent as these bytes (fetch
  // sends each char as one byte): the bytes as UTF-8, and U+FFFD for those
  // that are not
  const decoded = (sent) => Buffer.from(sent, 'latin1').toString('utf8')

  test(`${name}: what a handler does to its request's headers stays with that request`, async (t) => {
    let failure
    let count = 0
    const url = await start(t, (req, res) => {
      const n = count++
      try {
        // The same array every time it is asked for, and the same object
        const raw = req.rawHeaders
        assert.strictEqual(req.rawHeaders, raw)
        const at = raw.indexOf('x-probe')
        assert.ok(at >= 0 && at % 2 === 0, `x-probe among ${raw}`)
        assert.strictEqual(raw[at + 1], 'same')
        assert.ok(!raw.includes('x-mine'))
        if (n % 3 === 0) {
          // Before the headers object is made, and after
          raw[at + 1] = 'changed'
          raw.push('x-mine', 'yes')
          assert.strictEqual(req.headers['x-probe'], 'changed')
          assert.strictEqual(req.headers['x-mine'], 'yes')
        } else if (n % 3 === 1) {
          assert.strictEqual(req.headers['x-probe'], 'same')
          assert.strictEqual(req.headers['x-mine'], undefined)
          req.headers['x-probe'] = 'changed'
          req.headers['x-mine'] = 'yes'
          raw.length = 0
          assert.strictEqual(req.rawHeaders.length, 0)
        } else {
          req.rawHeaders = ['x-replaced', '1']
          assert.deepStrictEqual(req.rawHeaders, ['x-replaced', '1'])
          assert.deepStrictEqual({ ...req.headers }, { 'x-replaced': '1' })
        }
      } catch (err) {
        failure ??= err
      }
      res.end('ok')
    })
    // One connection after the other, and several at once
    for (let i = 0; i < 12; i++) {
      await (await fetch(url, { headers: { 'x-probe': 'same' } })).text()
      if (failure) throw failure
    }
    await Promise.all(
      Array.from({ length: 24 }, async () => (await fetch(url, { headers: { 'x-probe': 'same' } })).text()),
    )
    if (failure) throw failure
    assert.strictEqual(count, 36)
  })

  test(`${name}: request header values decode the same however often they repeat`, async (t) => {
    const url = await start(t, (req, res) => {
      res.setHeader('content-type', 'application/json')
      res.end(JSON.stringify([req.headers['x-test'], req.headers['x-other']]))
    })
    const values = [
      'alpha',
      'bravo',
      'alpha',
      'alpha',
      'bravo',
      // UTF-8 for "café", and the same length in ASCII
      'cafÃ©',
      'cafes',
      'cafÃ©',
      // Not UTF-8 at all
      'aÿb',
      'aÿb',
      'axb',
      // Longer than anything worth remembering
      'x'.repeat(200),
      'x'.repeat(199) + 'y',
      '',
      'alpha',
    ]
    for (const value of values) {
      const response = await fetch(url, { headers: { 'x-test': value, 'x-other': 'same' } })
      assert.deepStrictEqual(await response.json(), [decoded(value), 'same'], JSON.stringify(value))
    }
  })

  test(`${name}: many different header values of one length do not mix`, async (t) => {
    const url = await start(t, (req, res) => res.end(`${req.headers['x-test']}|${req.headers['x-other']}`))
    // Two passes, so that every value is asked for after others took its place
    for (let pass = 0; pass < 2; pass++) {
      await Promise.all(
        Array.from({ length: 600 }, async (_, i) => {
          const value = `v${String(i).padStart(4, '0')}`
          const other = `w${String(599 - i).padStart(4, '0')}`
          const response = await fetch(url, { headers: { 'x-test': value, 'x-other': other } })
          assert.strictEqual(await response.text(), `${value}|${other}`)
        }),
      )
    }
  })

  test(`${name}: string and buffer chunks of a response arrive as written`, async (t) => {
    const long = 'long '.repeat(5000)
    const bodies = {
      '/ascii': ['Hello World'],
      '/accent': ['café'],
      '/wide': ['日本語', ' €', ' \ud83d\ude00'],
      '/mixed': ['text ', Buffer.from('buffer '), new Uint8Array([98, 121, 116, 101, 115]), '', ' end'],
      '/long': [long, 'é'.repeat(3000)],
      '/empty': [''],
      '/none': [],
    }
    const url = await start(t, (req, res) => {
      const chunks = bodies[req.url]
      res.setHeader('content-type', 'text/plain; charset=utf-8')
      res.setHeader('x-note', 'café')
      for (const chunk of chunks.slice(0, -1)) res.write(chunk)
      if (chunks.length > 0) res.end(chunks[chunks.length - 1])
      else res.end()
    })
    for (let pass = 0; pass < 2; pass++) {
      const responses = await Promise.all(Object.keys(bodies).map((path) => fetch(url + path)))
      for (const response of responses) {
        const path = new URL(response.url).pathname
        const expected = Buffer.concat(bodies[path].map((chunk) => Buffer.from(chunk))).toString()
        assert.strictEqual(await response.text(), expected, path)
        // fetch reads header bytes as latin1
        assert.strictEqual(Buffer.from(response.headers.get('x-note'), 'latin1').toString(), 'café')
      }
    }
  })

  test(`${name}: one-character and repeated urls reach the handler unchanged`, async (t) => {
    const url = await start(t, (req, res) => res.end(req.url))
    const paths = ['/', '/', '/a', '/', '/b', '/a', '/api', '/apj', '/' + 'p'.repeat(100), '/?q=1', '/']
    for (const path of paths) {
      const response = await fetch(url + path)
      assert.strictEqual(await response.text(), path)
    }
  })

  test(`${name}: a response carries its own headers only, on a connection that is reused`, async (t) => {
    const url = await start(t, (req, res) => {
      const count = Number(req.headers['x-count'])
      for (let i = 0; i < count; i++) res.setHeader(`x-reply-${i}`, `${req.headers['x-tag']}-${i}`)
      res.end(String(count))
    })
    const { hostname, port } = new URL(url)
    const socket = connect(Number(port), hostname)
    t.after(() => socket.destroy())
    let received = ''
    socket.setEncoding('latin1')
    socket.on('data', (chunk) => (received += chunk))
    const responses = []
    // Head and body of the next response on the wire (every body is short)
    const next = async () => {
      for (;;) {
        const end = received.indexOf('\r\n\r\n')
        if (end !== -1) {
          const head = received.slice(0, end).toLowerCase()
          const length = Number(/content-length: (\d+)/.exec(head)[1])
          if (received.length >= end + 4 + length) {
            received = received.slice(end + 4 + length)
            return head.split('\r\n').slice(1)
          }
        }
        await once(socket, 'data')
      }
    }
    // More headers, fewer, none: in the request and in the response
    const counts = [3, 12, 0, 1, 40, 2, 0, 7]
    for (const [round, count] of counts.entries()) {
      const extra = Array.from({ length: count * 2 }, (_, i) => `x-request-${round}-${i}: sent-${i}\r\n`).join('')
      socket.write(`GET / HTTP/1.1\r\nhost: test\r\nx-count: ${count}\r\nx-tag: r${round}\r\n${extra}\r\n`)
      responses.push(await next())
    }
    for (const [round, count] of counts.entries()) {
      const custom = responses[round].filter((line) => line.startsWith('x-')).sort()
      const expected = Array.from({ length: count }, (_, i) => `x-reply-${i}: r${round}-${i}`).sort()
      assert.deepStrictEqual(custom, expected, `response ${round}`)
      // Nothing of a request, this one or an earlier one, comes back
      assert.deepStrictEqual(
        responses[round].filter((line) => /^(host|x-request|x-count|x-tag)/.test(line)),
        [],
      )
    }
  })

  test(`${name}: response header names are case-insensitive`, async (t) => {
    const url = await start(t, (req, res) => {
      res.setHeader('Content-Type', 'text/plain')
      res.setHeader('X-MiXed', 'first')
      res.setHeader('x-mixed', 'second')
      res.setHeader('X-Gone', 'gone')
      res.removeHeader('x-GONE')
      res.end(`${res.getHeader('CONTENT-TYPE')}|${res.getHeader('x-MIXED')}|${res.getHeader('X-Gone')}`)
    })
    for (let i = 0; i < 3; i++) {
      const response = await fetch(url)
      assert.strictEqual(response.headers.get('content-type'), 'text/plain')
      assert.strictEqual(response.headers.get('x-mixed'), 'second')
      assert.strictEqual(response.headers.get('x-gone'), null)
      assert.strictEqual(await response.text(), 'text/plain|second|undefined')
    }
  })
}
