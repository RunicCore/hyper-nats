import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import { U8x16 } from '#simd'
import { rewriteDtsSpecifiers } from '../../scripts/fix-dts-extensions.mjs'
import {
  decodeHeaders,
  ERR_INVALID_CONFIG,
  ERR_INVALID_SYNTAX,
  ERR_MAX_PAYLOAD,
  ERR_PROTOCOL_OP,
  headers,
  isIpLiteral,
  isValidKvKey,
  isValidQueueGroup,
  isValidSemver,
  isValidServiceName,
  isValidSubject,
  NatsConnectionError,
  NatsParser,
  NatsProtocolError,
  Nuid,
  parseServerUrl,
  validateTlsConfig,
  WireEncoder,
} from '../../src/index.ts'

describe('#simd U8x16.findByte', () => {
  it('finds bytes at boundary offsets and returns -1 when absent', () => {
    const buf = new Uint8Array([10, 20, 13, 10, 65, 66, 13, 10])
    assert.equal(U8x16.findByte(buf, 0, 13), 2)
    assert.equal(U8x16.findByte(buf, 2, 13), 2)
    assert.equal(U8x16.findByte(buf, 3, 13), 6)
    assert.equal(U8x16.findByte(buf, 7, 13), -1)
    assert.equal(U8x16.findByte(buf, 0, 99), -1)
    assert.throws(() => U8x16.findByte(buf, 100, 10), RangeError)
  })
})

describe('NatsParser', () => {
  it('parses INFO, MSG, HMSG, PING, PONG, +OK, and -ERR', () => {
    const events: string[] = []
    const parser = new NatsParser({
      onInfo: (json) => events.push(`INFO:${json}`),
      onMsg: (subj, sid, reply, data, hdrs) => {
        const text = new TextDecoder().decode(data)
        const h = hdrs?.get('x-trace') ?? ''
        const st = hdrs?.status ?? 0
        events.push(`MSG:${subj}:${sid}:${reply ?? ''}:${text}:${h}:${st}`)
      },
      onPing: () => events.push('PING'),
      onPong: () => events.push('PONG'),
      onOk: () => events.push('+OK'),
      onErr: (msg) => events.push(`-ERR:${msg}`),
    })

    const hdrBlock = 'NATS/1.0 200 OK\r\nX-Trace: abc-123\r\n\r\n'
    const body = 'hello'
    const total = hdrBlock.length + body.length
    const wire = [
      'INFO {"server_id":"S1","version":"2.11.0","max_payload":1048576}\r\n',
      'PING\r\n',
      'PONG\r\n',
      '+OK\r\n',
      "-ERR 'Permissions Violation for Publish'\r\n",
      'MSG foo.bar 1 _INBOX.1 5\r\nworld\r\n',
      `HMSG orders.new 2 ${hdrBlock.length} ${total}\r\n${hdrBlock}${body}\r\n`,
    ].join('')

    parser.feed(new TextEncoder().encode(wire))
    assert.equal(events.length, 7)
    assert.equal(events[1], 'PING')
    assert.equal(events[2], 'PONG')
    assert.equal(events[3], '+OK')
    assert.equal(events[4], '-ERR:Permissions Violation for Publish')
    assert.equal(events[5], 'MSG:foo.bar:1:_INBOX.1:world::0')
    assert.equal(events[6], 'MSG:orders.new:2::hello:abc-123:200')
  })

  it('handles 1-byte TCP fragmentation without losing frames', () => {
    const received: string[] = []
    const parser = new NatsParser({
      onInfo: () => {},
      onMsg: (subj, _sid, _reply, data) => {
        received.push(`${subj}=${new TextDecoder().decode(data)}`)
      },
      onPing: () => received.push('PING'),
      onPong: () => {},
      onOk: () => {},
      onErr: () => {},
    })

    const wire = new TextEncoder().encode(
      'MSG a.b 1 3\r\none\r\nPING\r\nMSG c.d 2 0\r\n\r\nMSG e.f 3 5\r\nthree\r\n',
    )
    for (let i = 0; i < wire.length; i++) {
      parser.feed(wire.subarray(i, i + 1))
    }
    assert.deepEqual(received, ['a.b=one', 'PING', 'c.d=', 'e.f=three'])
  })

  it('aborts feed() immediately when reset() is called synchronously inside a handler', () => {
    const events: string[] = []
    let parser: NatsParser | undefined
    parser = new NatsParser({
      onInfo: () => {
        events.push('INFO')
        parser?.reset()
      },
      onMsg: (subj) => events.push(`MSG:${subj}`),
      onPing: () => events.push('PING'),
      onPong: () => events.push('PONG'),
      onOk: () => {},
      onErr: () => {},
    })

    const wire = new TextEncoder().encode(
      'INFO {"server_id":"S1","version":"2.11.0","max_payload":1048576}\r\nPING\r\nMSG dead.sock 1 2\r\nhi\r\n',
    )
    parser.feed(wire)
    assert.deepEqual(events, ['INFO'])
  })

  it('rejects oversized control line, payload cap violation, and missing trailing CRLF', () => {
    const noop = {
      onInfo: () => {},
      onMsg: () => {},
      onPing: () => {},
      onPong: () => {},
      onOk: () => {},
      onErr: () => {},
    }

    const p1 = new NatsParser(noop)
    const hugeLine = new Uint8Array(70_000).fill(65)
    assert.throws(() => p1.feed(hugeLine), (err: unknown) => {
      return err instanceof NatsProtocolError && err.code === ERR_PROTOCOL_OP && err.fatal
    })

    const p2 = new NatsParser(noop)
    p2.setMaxPayload(16)
    assert.throws(
      () => p2.feed(new TextEncoder().encode('MSG x 1 999999\r\n')),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_MAX_PAYLOAD,
    )

    const p3 = new NatsParser(noop)
    assert.throws(
      () => p3.feed(new TextEncoder().encode('MSG x 1 3\r\nabcXX')),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_PROTOCOL_OP,
    )
  })
})

describe('MsgHeaders & WireEncoder', () => {
  it('supports case-insensitive lookup and case-preserving serialization', () => {
    const h = headers(503, 'No Responders')
    h.set('Nats-Msg-Id', 'id-1')
    h.append('X-Tag', 'alpha')
    h.append('x-tag', 'beta')
    assert.equal(h.get('nats-msg-id'), 'id-1')
    assert.deepEqual(h.values('X-TAG'), ['alpha', 'beta'])

    const encoded = h.encode()
    const decoded = decodeHeaders(encoded, 0, encoded.length, new TextDecoder())
    assert.equal(decoded.status, 503)
    assert.equal(decoded.description, 'No Responders')
    assert.equal(decoded.get('NATS-MSG-ID'), 'id-1')
    assert.deepEqual(decoded.values('x-tag'), ['alpha', 'beta'])
  })

  it('rejects CR/LF injection in status description, invalid status codes, and marks wire header errors fatal', () => {
    assert.throws(
      () => headers(200, 'OK\r\nX-Injected: yes'),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX,
    )
    assert.throws(
      () => headers(99, 'Too Low'),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX,
    )
    assert.throws(
      () => headers(1000, 'Too High'),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX,
    )
    const mutable = headers(200, 'OK')
    mutable.description = 'Bad\nLine'
    assert.throws(
      () => mutable.encodeToString(),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX,
    )

    const badWire = new TextEncoder().encode('NATS/1.0\r\nBad Key: val\r\n\r\n')
    assert.throws(
      () => decodeHeaders(badWire, 0, badWire.length, new TextDecoder()),
      (err: unknown) =>
        err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX && err.fatal === true,
    )
  })

  it('encodes PUB and HPUB with exact UTF-8 byte lengths', () => {
    const enc = new WireEncoder(16)
    const payload = enc.encodeUtf8('xin chào 🚀')
    assert.equal(payload.length, 14)
    const pub = new TextDecoder().decode(enc.encodePub('greet', payload, '_INBOX.1'))
    assert.equal(pub, 'PUB greet _INBOX.1 14\r\nxin chào 🚀\r\n')

    const h = headers()
    h.set('K', 'V')
    const hpub = enc.encodeHpub('greet', h, payload)
    assert.equal(hpub.wirePayloadBytes, h.encode().length + payload.length)

    // Payloads larger than initial scratch buffer must preserve the control line prefix
    const bigEnc = new WireEncoder()
    const bigPayload = new Uint8Array(65_536)
    bigPayload.fill(65)
    const bigPub = bigEnc.encodePub('obj.chunk', bigPayload, '_INBOX.big')
    const prefixStr = new TextDecoder().decode(bigPub.subarray(0, 32))
    assert.equal(prefixStr, 'PUB obj.chunk _INBOX.big 65536\r\n')
    assert.equal(bigPub[32], 65)
    assert.equal(bigPub[bigPub.length - 2], 13)
    assert.equal(bigPub[bigPub.length - 1], 10)

    const bigHpubEnc = new WireEncoder()
    const bigHpub = bigHpubEnc.encodeHpub('obj.hchunk', h, bigPayload, '_INBOX.hbig')
    const hPrefix = new TextDecoder().decode(bigHpub.frame.subarray(0, 38))
    assert.ok(hPrefix.startsWith('HPUB obj.hchunk _INBOX.hbig '))
  })
})

describe('Unified Scanners, Server URL Scanner, TLS Validation, NUID & DTS Rewriter', () => {
  it('validates subjects, queue groups, KV keys, service names, and semver', () => {
    assert.equal(isValidSubject('orders.created', false), true)
    assert.equal(isValidSubject('orders.*', false), false)
    assert.equal(isValidSubject('orders.*', true), true)
    assert.equal(isValidSubject('orders.>', true), true)
    assert.equal(isValidSubject('orders.>.more', true), false)
    assert.equal(isValidSubject('orders..bad', true), false)

    assert.equal(isValidQueueGroup('workers-1'), true)
    assert.equal(isValidQueueGroup('bad queue'), false)

    assert.equal(isValidKvKey('user/profile_1=ok.v2', false), true)
    assert.equal(isValidKvKey('.leading', false), false)
    assert.equal(isValidKvKey('bad space', false), false)
    assert.equal(isValidKvKey('user.*', true), true)

    assert.equal(isValidServiceName('orders_svc-1'), true)
    assert.equal(isValidServiceName('bad.svc'), false)

    assert.equal(isValidSemver('1.2.3'), true)
    assert.equal(isValidSemver('1.2.3-rc.1+build.42'), true)
    assert.equal(isValidSemver('01.2.3'), false)
    assert.equal(isValidSemver('1.2'), false)
  })

  it('detects IP literals and rejects conflicting TLS verification configs', () => {
    assert.equal(isIpLiteral('127.0.0.1'), true)
    assert.equal(isIpLiteral('10.0.0.255'), true)
    assert.equal(isIpLiteral('::1'), true)
    assert.equal(isIpLiteral('fe80::1'), true)
    assert.equal(isIpLiteral('localhost'), false)
    assert.equal(isIpLiteral('nats.example.com'), false)
    assert.equal(isIpLiteral('999.0.0.1'), false)

    assert.throws(
      () => validateTlsConfig({ mode: 'tls-first', verification: 'full', rejectUnauthorized: false }),
      (err: unknown) => err instanceof NatsConnectionError && err.code === ERR_INVALID_CONFIG,
    )
    assert.throws(
      () => validateTlsConfig({ mode: 'starttls', verification: 'insecure', rejectUnauthorized: true }),
      (err: unknown) => err instanceof NatsConnectionError && err.code === ERR_INVALID_CONFIG,
    )
    assert.throws(
      () =>
        validateTlsConfig({
          mode: 'auto',
          verification: 'ca',
          checkServerIdentity: () => undefined,
        }),
      (err: unknown) => err instanceof NatsConnectionError && err.code === ERR_INVALID_CONFIG,
    )
  })

  it('parses server URLs including IPv6, tls://, and credentials', () => {
    const u1 = parseServerUrl('nats://alice:s3cr3t@127.0.0.1:4222')
    assert.equal(u1.scheme, 'nats')
    assert.equal(u1.user, 'alice')
    assert.equal(u1.pass, 's3cr3t')
    assert.equal(u1.host, '127.0.0.1')
    assert.equal(u1.port, 4222)

    const u2 = parseServerUrl('tls://tok123@[::1]:4223')
    assert.equal(u2.scheme, 'tls')
    assert.equal(u2.token, 'tok123')
    assert.equal(u2.host, '::1')
    assert.equal(u2.port, 4223)

    const u3 = parseServerUrl('localhost')
    assert.equal(u3.host, 'localhost')
    assert.equal(u3.port, 4222)

    assert.throws(
      () => parseServerUrl('http://localhost:4222'),
      (err: unknown) => err instanceof NatsConnectionError && err.code === ERR_INVALID_CONFIG,
    )
    assert.throws(
      () => headers().set('Bad:Key', 'val'),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX,
    )
  })

  it('generates unique 22-character unbiased Base62 NUIDs', () => {
    const nuid = new Nuid()
    const seen = new Set<string>()
    let hasLower = false
    for (let i = 0; i < 2_000; i++) {
      const id = nuid.next()
      assert.equal(id.length, 22)
      assert.equal(seen.has(id), false)
      for (let j = 0; j < id.length; j++) {
        const c = id.charCodeAt(j)
        const ok = (c >= 48 && c <= 57) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122)
        assert.equal(ok, true)
        if (c >= 97 && c <= 122) hasLower = true
      }
      seen.add(id)
    }
    assert.equal(hasLower, true)
  })

  it('rewrites relative .ts specifiers in .d.ts via character scanner without touching comments or literals', () => {
    const input = [
      "// import { X } from './commented.ts'",
      "/* export * from '../block.ts' */",
      "import type { Foo } from './foo.ts';",
      'export { Bar } from "../bar/baz.ts";',
      "export type Dyn = import('./dyn.ts').Thing;",
      "import './side.ts';",
      "export type KeepDts = import('./types.d.ts').Ok;",
      "export declare const example = './not-an-import.ts';",
    ].join('\n')

    const expected = [
      "// import { X } from './commented.ts'",
      "/* export * from '../block.ts' */",
      "import type { Foo } from './foo.js';",
      'export { Bar } from "../bar/baz.js";',
      "export type Dyn = import('./dyn.js').Thing;",
      "import './side.js';",
      "export type KeepDts = import('./types.d.ts').Ok;",
      "export declare const example = './not-an-import.ts';",
    ].join('\n')

    assert.equal(rewriteDtsSpecifiers(input), expected)
  })
})
