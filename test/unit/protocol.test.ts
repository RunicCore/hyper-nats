import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import { U8x16 } from '#simd'
import {
  decodeHeaders,
  ERR_INVALID_CONFIG,
  ERR_INVALID_SYNTAX,
  ERR_MAX_PAYLOAD,
  ERR_PROTOCOL_OP,
  headers,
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
  })
})

describe('Unified Scanners, Server URL Scanner & NUID', () => {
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

  it('generates unique 22-character base36 NUIDs', () => {
    const nuid = new Nuid()
    const seen = new Set<string>()
    for (let i = 0; i < 10_000; i++) {
      const id = nuid.next()
      assert.equal(id.length, 22)
      assert.equal(seen.has(id), false)
      seen.add(id)
    }
  })
})
