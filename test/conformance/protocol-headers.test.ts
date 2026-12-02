import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import {
  decodeHeaders,
  ERR_INVALID_SYNTAX,
  ERR_PROTOCOL_OP,
  headers,
  isValidKvKey,
  isValidQueueGroup,
  isValidSubject,
  NatsParser,
  NatsProtocolError,
} from '../../src/index.ts'
import { parseJsAckReply } from '../../src/jetstream/index.ts'

describe('Protocol & Headers Conformance Suite', () => {
  it('fuzzes 1-byte TCP fragmentation across mixed control, MSG, and HMSG streams', () => {
    const frames: string[] = []
    const parser = new NatsParser({
      onInfo: (j) => frames.push(`INFO:${j.length}`),
      onMsg: (subj, sid, reply, data, hdrs) => {
        frames.push(
          `MSG:${subj}:${sid}:${reply ?? '-'}:${hdrs?.status ?? 0}:${hdrs?.get('x-id') ?? '-'}:${data.length}`,
        )
      },
      onPing: () => frames.push('PING'),
      onPong: () => frames.push('PONG'),
      onOk: () => frames.push('+OK'),
      onErr: (m) => frames.push(`-ERR:${m}`),
    })

    const h1 = headers(100, 'Idle Heartbeat')
    h1.set('Nats-Last-Consumer', '5')
    const h1Bytes = h1.encode()

    const h2 = headers()
    h2.set('X-Id', 'msg-42')
    const h2Bytes = h2.encode()
    const h2Body = new TextEncoder().encode('binary\r\npayload')

    const parts = [
      new TextEncoder().encode('INFO {"server_id":"S","version":"2.11.0","max_payload":1048576}\r\n'),
      new TextEncoder().encode('PING\r\n+OK\r\nPONG\r\n'),
      new TextEncoder().encode(`HMSG _INBOX.1 9 ${h1Bytes.length} ${h1Bytes.length}\r\n`),
      h1Bytes,
      new TextEncoder().encode('\r\n'),
      new TextEncoder().encode(
        `HMSG orders.paid 3 _INBOX.reply ${h2Bytes.length} ${h2Bytes.length + h2Body.length}\r\n`,
      ),
      h2Bytes,
      h2Body,
      new TextEncoder().encode('\r\n'),
      new TextEncoder().encode("-ERR 'Stale Connection'\r\n"),
    ]

    let totalLen = 0
    for (let i = 0; i < parts.length; i++) totalLen += parts[i]?.length ?? 0
    const stream = new Uint8Array(totalLen)
    let off = 0
    for (let i = 0; i < parts.length; i++) {
      const p = parts[i]
      if (p !== undefined) {
        stream.set(p, off)
        off += p.length
      }
    }

    // Feed 1 byte at a time
    for (let i = 0; i < stream.length; i++) {
      parser.feed(stream.subarray(i, i + 1))
    }

    assert.deepEqual(frames, [
      'INFO:57',
      'PING',
      '+OK',
      'PONG',
      'MSG:_INBOX.1:9:-:100:-:0',
      'MSG:orders.paid:3:_INBOX.reply:0:msg-42:15',
      '-ERR:Stale Connection',
    ])
  })

  it('rejects adversarial malformed wire frames', () => {
    const malformedInputs = [
      'UNKNOWN_OP foo\r\n',
      'MSG onlytwo\r\n',
      'MSG sub notanumber 5\r\n',
      'HMSG sub 1 20 10\r\n', // hdrLen > totalLen
      'MSG sub 1 2\r\nhiXX', // bad trailing CRLF
      '\r\n', // empty control line
    ]
    for (let i = 0; i < malformedInputs.length; i++) {
      const wire = malformedInputs[i]
      if (wire === undefined) continue
      const parser = new NatsParser({
        onInfo: () => {},
        onMsg: () => {},
        onPing: () => {},
        onPong: () => {},
        onOk: () => {},
        onErr: () => {},
      })
      assert.throws(
        () => parser.feed(new TextEncoder().encode(wire)),
        (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_PROTOCOL_OP && err.fatal,
        `Expected protocol error for input: ${JSON.stringify(wire)}`,
      )
    }
  })

  it('validates NATS/1.0 header status lines and rejects malformed headers', () => {
    const dec = new TextDecoder()
    const statusOnly = new TextEncoder().encode('NATS/1.0 503\r\n\r\n')
    const h = decodeHeaders(statusOnly, 0, statusOnly.length, dec)
    assert.equal(h.status, 503)
    assert.equal(h.description, undefined)

    const badPrefix = new TextEncoder().encode('HTTP/1.1 200 OK\r\n\r\n')
    assert.throws(
      () => decodeHeaders(badPrefix, 0, badPrefix.length, dec),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX,
    )

    const noColon = new TextEncoder().encode('NATS/1.0\r\nBrokenLine\r\n\r\n')
    assert.throws(
      () => decodeHeaders(noColon, 0, noColon.length, dec),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX,
    )
  })

  it('enforces subject, queue, KV key, and $JS.ACK conformance matrices', () => {
    const validPub = ['a', 'a.b.c', '$JS.API.INFO', '_INBOX.123']
    const invalidPub = ['', '.', '.a', 'a.', 'a..b', 'a b', 'a.*', 'a.>']
    for (const s of validPub) assert.equal(isValidSubject(s, false), true, s)
    for (const s of invalidPub) assert.equal(isValidSubject(s, false), false, s)

    const validSub = ['*', '>', 'a.*', 'a.*.b', 'a.>']
    const invalidSub = ['a*b', 'a.>.b', 'a>']
    for (const s of validSub) assert.equal(isValidSubject(s, true), true, s)
    for (const s of invalidSub) assert.equal(isValidSubject(s, true), false, s)

    assert.equal(isValidQueueGroup('q'), true)
    assert.equal(isValidQueueGroup(''), false)
    assert.equal(isValidQueueGroup('a\tb'), false)

    assert.equal(isValidKvKey('a/b_c-d=e.f', false), true)
    assert.equal(isValidKvKey('a..b', false), false)
    assert.equal(isValidKvKey('a$', false), false)

    assert.throws(
      () => parseJsAckReply('$JS.ACK.too.short'),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX,
    )
  })
})
