import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import {
  connect,
  ERR_INVALID_SYNTAX,
  ERR_JETSTREAM_PULL_TERMINAL,
  ERR_KV_CAS_MISMATCH,
  NatsJetStreamError,
  NatsKvError,
  NatsProtocolError,
} from '../../src/index.ts'
import {
  jetstream,
  jetstreamManager,
  parseJsAckReply,
} from '../../src/jetstream/index.ts'
import { createBucket } from '../../src/kv/index.ts'
import { createObjectStore } from '../../src/obj/index.ts'
import { addService } from '../../src/services/index.ts'
import { MockNatsServer } from './mock-nats.ts'

describe('JetStream, KV, Object Store & Services', () => {
  it('supports JetStream publish, dedup, pull consumer, ack/nak, and 409 leadership failover', async () => {
    const server = new MockNatsServer(505)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })

    const jsm = jetstreamManager(nc)
    const info = await jsm.streams.add({ name: 'ORDERS', subjects: ['orders.*'] })
    assert.equal(info.config.name, 'ORDERS')

    await using js = jetstream(nc)
    const ack1 = await js.publish('orders.created', 'order-1', { msgId: 'm-1' })
    assert.equal(ack1.stream, 'ORDERS')
    assert.equal(ack1.seq, 1)
    assert.equal(ack1.duplicate, false)

    // Dedup via Nats-Msg-Id
    const ackDup = await js.publish('orders.created', 'order-1', { msgId: 'm-1' })
    assert.equal(ackDup.duplicate, true)

    // Async pipelined publish
    const pending = await js.publishAsync('orders.created', 'order-2')
    const ack2 = await pending.ack
    assert.equal(ack2.seq, 2)
    await js.publishAckPending()

    await jsm.consumers.add('ORDERS', { durable_name: 'worker', ack_policy: 'explicit' })
    const consumer = js.consumer('ORDERS', 'worker')

    // Inject transient 409 Leadership Change -> consume() recovers automatically
    server.injectNextPull409LeadershipChange = true
    const ac = new AbortController()
    const got: string[] = []
    for await (const msg of consumer.consume({ maxMessages: 2, expiresMs: 200, signal: ac.signal })) {
      got.push(`${msg.seq}:${msg.string()}`)
      msg.ack()
      if (got.length === 2) {
        ac.abort()
        break
      }
    }
    assert.deepEqual(got, ['1:order-1', '2:order-2'])

    // Delete consumer -> terminal 409 Consumer Deleted
    await consumer.delete()
    await assert.rejects(async () => {
      for await (const _m of consumer.fetch({ maxMessages: 1, expiresMs: 200 })) {
        // unreachable
      }
    }, (err: unknown) => err instanceof NatsJetStreamError && err.code === ERR_JETSTREAM_PULL_TERMINAL)
  })

  it('parses 9-token v1 and 11-token v2 $JS.ACK replies with lossless bigint nanos', () => {
    const v1 = parseJsAckReply('$JS.ACK.ORDERS.worker.1.42.7.1700000000123456789.3')
    assert.equal(v1.domain, undefined)
    assert.equal(v1.stream, 'ORDERS')
    assert.equal(v1.consumer, 'worker')
    assert.equal(v1.delivered, 1)
    assert.equal(v1.streamSeq, 42)
    assert.equal(v1.consumerSeq, 7)
    assert.equal(v1.timestampNanos, 1700000000123456789n)
    assert.equal(v1.pending, 3)

    const v2 = parseJsAckReply('$JS.ACK.hub.accHash99.ORDERS.worker.2.100.10.1700000000999888777.0')
    assert.equal(v2.domain, 'hub')
    assert.equal(v2.accountHash, 'accHash99')
    assert.equal(v2.streamSeq, 100)
    assert.equal(v2.timestampNanos, 1700000000999888777n)

    const v2NoDomain = parseJsAckReply('$JS.ACK._.acc1.S.C.1.1.1.1000000.0')
    assert.equal(v2NoDomain.domain, undefined)
  })

  it('supports KV CRUD, CAS create-after-delete, keys, and strict key validation', async () => {
    const server = new MockNatsServer(606)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })
    const js = jetstream(nc)
    await using store = await createBucket(js, 'profiles', { history: 5 })

    // Invalid KV key rejected by character scanner
    await assert.rejects(
      () => store.put('bad key!', 'x'),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX,
    )

    const rev1 = await store.create('user.alice', 'v1')
    assert.equal(rev1, 1)

    // Duplicate create fails with CAS mismatch
    await assert.rejects(
      () => store.create('user.alice', 'v2'),
      (err: unknown) => err instanceof NatsKvError && err.code === ERR_KV_CAS_MISMATCH,
    )

    const rev2 = await store.update('user.alice', 'v2', rev1)
    assert.equal(rev2, 2)
    const entry = await store.get('user.alice')
    assert.equal(entry?.string(), 'v2')

    // Delete hides key from get() and keys(), and allows ADR-8 create-after-delete
    await store.delete('user.alice')
    assert.equal(await store.get('user.alice'), null)
    assert.deepEqual(await store.keys(), [])

    const rev4 = await store.create('user.alice', 'reborn')
    assert.equal(rev4, 4)
    assert.equal((await store.get('user.alice'))?.string(), 'reborn')
    assert.deepEqual(await store.keys(), ['user.alice'])
  })

  it('supports Object Store multi-chunk put/get, 0-byte objects, and delete', async () => {
    const server = new MockNatsServer(707)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })
    const js = jetstream(nc)
    await using obs = await createObjectStore(js, 'assets')

    // 0-byte object short-circuits cleanly
    const emptyInfo = await obs.put({ name: 'empty.bin' }, new Uint8Array(0))
    assert.equal(emptyInfo.chunks, 0)
    const emptyBytes = await obs.getBytes('empty.bin')
    assert.equal(emptyBytes.length, 0)

    // Multi-chunk object with SHA-256 verification
    const payload = new Uint8Array(256)
    for (let i = 0; i < payload.length; i++) payload[i] = i & 0xff
    const info = await obs.put(
      { name: 'blob.bin', options: { max_chunk_size: 64 } },
      payload,
    )
    assert.equal(info.chunks, 4)
    assert.equal(info.size, 256)

    const fetched = await obs.getBytes('blob.bin')
    assert.deepEqual(fetched, payload)

    await obs.delete('blob.bin')
    assert.equal(await obs.info('blob.bin'), null)
  })

  it('supports ADR-32 Services $SRV.PING/INFO/STATS, nested groups, and error headers', async () => {
    const server = new MockNatsServer(808)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })

    await using svc = addService(nc, {
      name: 'calc',
      version: '1.0.0',
      description: 'Calculator service',
      queueGroup: '',
    })
    const v1 = svc.addGroup('v1')
    const math = v1.addGroup('math')
    math.addEndpoint('add', (msg) => {
      msg.respond('10')
    })
    math.addEndpoint('fail', () => {
      throw new Error('boom')
    })

    const pingReply = await nc.request('$SRV.PING.calc')
    const pingText = pingReply.string()
    assert.ok(pingText.includes('"name":"calc"'))
    assert.ok(pingText.includes('"version":"1.0.0"'))

    const okReply = await nc.request('v1.math.add', '3+7')
    assert.equal(okReply.string(), '10')

    const errReply = await nc.request('v1.math.fail', 'bad')
    assert.equal(errReply.headers?.get('Nats-Service-Error'), 'boom')
    assert.equal(errReply.headers?.get('Nats-Service-Error-Code'), '500')

    const stats = svc.stats()
    assert.equal(stats.endpoints.length, 2)
    assert.equal(stats.endpoints[0]?.queue_group, '')
    assert.equal(stats.endpoints[0]?.num_requests, 1)
    assert.equal(stats.endpoints[1]?.num_errors, 1)
    assert.equal(stats.endpoints[1]?.last_error, 'boom')
  })
})
