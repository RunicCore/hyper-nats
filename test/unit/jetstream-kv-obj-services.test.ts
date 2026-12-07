import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import {
  connect,
  ERR_DISCONNECTED,
  ERR_INVALID_CONFIG,
  ERR_INVALID_SYNTAX,
  ERR_JETSTREAM_NOT_ENABLED,
  ERR_JETSTREAM_PULL_TERMINAL,
  ERR_JETSTREAM_TIMEOUT,
  ERR_KV_CAS_MISMATCH,
  ERR_OBJECT_NOT_FOUND,
  headers,
  NatsConnectionError,
  NatsJetStreamError,
  NatsKvError,
  NatsObjectError,
  NatsObjectIntegrityError,
  NatsProtocolError,
  NatsTimeoutError,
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
  it('supports JetStream publish, dedup, pull consumer, ackSync retry, getMessage headers, enums, and 409 failover', async () => {
    const server = new MockNatsServer(505)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })

    const jsm = jetstreamManager(nc, { timeoutMs: 200 })
    const info = await jsm.streams.add({
      name: 'ORDERS',
      subjects: ['orders.*'],
      retention: 'limits',
      storage: 'memory',
      discard: 'old',
    })
    assert.equal(info.config.name, 'ORDERS')
    assert.equal(info.config.retention, 'limits')
    assert.equal(info.config.storage, 'memory')
    assert.equal(info.config.discard, 'old')

    await using js = jetstream(nc, { timeoutMs: 200 })
    const pubHdrs = headers()
    pubHdrs.set('X-Order-Source', 'web')
    const ack1 = await js.publish('orders.created', 'order-1', { msgId: 'm-1', headers: pubHdrs })
    assert.equal(ack1.stream, 'ORDERS')
    assert.equal(ack1.seq, 1)
    assert.equal(ack1.duplicate, false)

    // getMessage decodes Base64 hdrs
    const stored = await jsm.streams.getMessage('ORDERS', { seq: 1 })
    assert.ok(stored !== null)
    assert.equal(stored.headers.get('X-Order-Source'), 'web')

    // Dedup via Nats-Msg-Id
    const ackDup = await js.publish('orders.created', 'order-1', { msgId: 'm-1' })
    assert.equal(ackDup.duplicate, true)

    // Async pipelined publish
    const pending = await js.publishAsync('orders.created', 'order-2')
    const ack2 = await pending.ack
    assert.equal(ack2.seq, 2)
    await js.publishAckPending()

    const cInfo = await jsm.consumers.add('ORDERS', {
      durable_name: 'worker',
      deliver_policy: 'all',
      ack_policy: 'explicit',
      replay_policy: 'instant',
    })
    assert.equal(cInfo.config.deliver_policy, 'all')
    assert.equal(cInfo.config.ack_policy, 'explicit')
    assert.equal(cInfo.config.replay_policy, 'instant')

    const consumer = js.consumer('ORDERS', 'worker')

    // Inject transient 409 Leadership Change -> consume() recovers automatically
    server.injectNextPull409LeadershipChange = true
    server.failNextAckSync = true
    const ac = new AbortController()
    const got: string[] = []
    for await (const msg of consumer.consume({ maxMessages: 2, expiresMs: 200, signal: ac.signal })) {
      got.push(`${msg.seq}:${msg.string()}`)
      if (msg.seq === 1) {
        // First ackSync fails -> didAck must reset to false so retry succeeds!
        await assert.rejects(() => msg.ackSync(200))
        assert.equal(msg.didAck, false)
        await msg.ackSync(200)
        assert.equal(msg.didAck, true)
      } else {
        msg.ack()
      }
      if (got.length === 2) {
        ac.abort()
        break
      }
    }
    assert.deepEqual(got, ['1:order-1', '2:order-2'])

    // directGet maps timeout -> ERR_JETSTREAM_TIMEOUT (3003) and 503 -> ERR_JETSTREAM_NOT_ENABLED (4103)
    server.silentDirectGet = true
    await assert.rejects(
      () => js.directGet('ORDERS', { seq: 1 }),
      (err: unknown) => err instanceof NatsTimeoutError && err.code === ERR_JETSTREAM_TIMEOUT,
    )
    server.silentDirectGet = false
    server.disableJetStream = true
    await assert.rejects(
      () => js.directGet('ORDERS', { seq: 1 }),
      (err: unknown) => err instanceof NatsJetStreamError && err.code === ERR_JETSTREAM_NOT_ENABLED,
    )
    server.disableJetStream = false

    // Delete consumer -> terminal 409 Consumer Deleted
    await consumer.delete()
    await assert.rejects(async () => {
      for await (const _m of consumer.fetch({ maxMessages: 1, expiresMs: 200 })) {
        // unreachable
      }
    }, (err: unknown) => err instanceof NatsJetStreamError && err.code === ERR_JETSTREAM_PULL_TERMINAL)
  })

  it('OrderedConsumer detects 100 Idle Heartbeat Nats-Last-Consumer mismatch and cleans up ephemeral consumers', async () => {
    const server = new MockNatsServer(506)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })
    const jsm = jetstreamManager(nc)
    await jsm.streams.add({ name: 'EVENTS', subjects: ['ev.*'] })
    const js = jetstream(nc)
    await js.publish('ev.1', 'one')
    await js.publish('ev.2', 'two')

    // Inject heartbeat reporting Nats-Last-Consumer: 5 while client received 0 -> forces recreate
    server.injectNextPullHeartbeatLastConsumer = 5
    const ordered = js.orderedConsumer('EVENTS', { maxResetAttempts: 3 })
    const ac = new AbortController()
    const got: string[] = []
    for await (const msg of ordered.consume({ maxMessages: 2, expiresMs: 200, signal: ac.signal })) {
      got.push(`${msg.seq}:${msg.string()}`)
      if (got.length === 2) {
        ac.abort()
        break
      }
    }
    assert.deepEqual(got, ['1:one', '2:two'])
    assert.ok(server.createdConsumers.length >= 2)
    await nc.flush()
    assert.ok(server.deletedConsumers.length >= 1)
  })

  it('AtomicBatchPublisher commits normally and fails fast on mid-batch disconnect', async () => {
    const server = new MockNatsServer(507)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      reconnectTimeWaitMs: 10,
      reconnectJitterMs: 0,
      transportFactory: server.createTransportFactory(),
    })
    const jsm = jetstreamManager(nc)
    await jsm.streams.add({ name: 'BATCHES', subjects: ['batch.*'], allow_atomic: true })
    const js = jetstream(nc)

    const b1 = js.batch()
    b1.add('batch.item', 'a')
    b1.add('batch.item', 'b')
    const ack = await b1.commit('batch.item', 'c')
    assert.equal(ack.stream, 'BATCHES')
    assert.equal(ack.batchSize, 3)

    // Mid-batch disconnect must fail fast with ERR_DISCONNECTED
    const b2 = js.batch()
    b2.add('batch.item', 'x')
    const client = Array.from(server.clients)[0]
    assert.ok(client !== undefined)
    client.forceDisconnect()
    await Promise.resolve()

    assert.throws(
      () => b2.add('batch.item', 'y'),
      (err: unknown) => err instanceof NatsConnectionError && err.code === ERR_DISCONNECTED,
    )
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

  it('supports KV CRUD, CAS create-after-delete, key-filtered history, and empty-bucket watcher onInitialized', async () => {
    const server = new MockNatsServer(606)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })
    const js = jetstream(nc)
    await using store = await createBucket(js, 'profiles', { history: 5 })

    // Empty-bucket watch fires onInitialized immediately
    let initializedFired = false
    const watchAc = new AbortController()
    const watcher = store.watch('>', {
      signal: watchAc.signal,
      onInitialized: () => {
        initializedFired = true
        watchAc.abort()
      },
    })
    for await (const _entry of watcher) {
      // empty bucket
    }
    assert.equal(initializedFired, true)

    // Invalid KV key rejected by character scanner
    await assert.rejects(
      () => store.put('bad key!', 'x'),
      (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_SYNTAX,
    )

    const rev1 = await store.create('user.alice', 'v1')
    assert.equal(rev1, 1)
    await store.put('user.bob', 'other-key')

    // Duplicate create fails with CAS mismatch
    await assert.rejects(
      () => store.create('user.alice', 'v2'),
      (err: unknown) => err instanceof NatsKvError && err.code === ERR_KV_CAS_MISMATCH,
    )

    const rev3 = await store.update('user.alice', 'v2', rev1)
    assert.equal(rev3, 3)
    const entry = await store.get('user.alice')
    assert.equal(entry?.string(), 'v2')

    // Key-filtered history returns only user.alice revisions
    const hist = await store.history('user.alice')
    assert.deepEqual(
      hist.map((e) => `${e.key}:${e.string()}`),
      ['user.alice:v1', 'user.alice:v2'],
    )

    // Delete hides key from get() and keys(), and allows ADR-8 create-after-delete
    await store.delete('user.alice')
    assert.equal(await store.get('user.alice'), null)
    assert.deepEqual(await store.keys(), ['user.bob'])

    const rev5 = await store.create('user.alice', 'reborn')
    assert.equal(rev5, 5)
    assert.equal((await store.get('user.alice'))?.string(), 'reborn')
  })

  it('supports Object Store headers, rawInfo, link-safe put/delete, addLink validation, chunk-count check, and seal()', async () => {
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

    // Multi-chunk object with preserved ObjectMeta.headers & SHA-256 verification
    const payload = new Uint8Array(256)
    for (let i = 0; i < payload.length; i++) payload[i] = i & 0xff
    const info = await obs.put(
      {
        name: 'blob.bin',
        headers: { 'Content-Type': ['application/octet-stream'] },
        options: { max_chunk_size: 64 },
      },
      payload,
    )
    assert.equal(info.chunks, 4)
    assert.equal(info.size, 256)
    const readInfo = await obs.info('blob.bin')
    assert.deepEqual(readInfo?.headers, { 'Content-Type': ['application/octet-stream'] })

    const fetched = await obs.getBytes('blob.bin')
    assert.deepEqual(fetched, payload)

    // Link safety: rawInfo does not dereference, deleting or overwriting link preserves target chunks
    const linkInfo = await obs.addLink('alias.bin', info)
    const rawLink = await obs.rawInfo('alias.bin')
    assert.equal(rawLink?.name, 'alias.bin')
    assert.equal(rawLink?.options?.link?.name, 'blob.bin')
    assert.deepEqual(await obs.getBytes('alias.bin'), payload)

    // addLink rejects linking to another link or to a deleted object
    await assert.rejects(
      () => obs.addLink('double-link.bin', linkInfo),
      (err: unknown) => err instanceof NatsObjectError && err.code === ERR_INVALID_CONFIG,
    )
    await assert.rejects(
      () => obs.addLink('dead-link.bin', { ...info, deleted: true }),
      (err: unknown) => err instanceof NatsObjectError && err.code === ERR_OBJECT_NOT_FOUND,
    )

    // Deleting the link writes link's own name in tombstone and does NOT purge blob.bin chunks!
    await obs.delete('alias.bin')
    assert.equal(await obs.rawInfo('alias.bin', false), null)
    const tombstone = await obs.rawInfo('alias.bin', true)
    assert.equal(tombstone?.name, 'alias.bin')
    assert.equal(tombstone?.deleted, true)
    assert.deepEqual(await obs.getBytes('blob.bin'), payload)

    // Overwriting a link with put() does NOT purge target chunks!
    await obs.addLink('alias2.bin', info)
    await obs.put({ name: 'alias2.bin' }, new Uint8Array([1, 2, 3]))
    assert.deepEqual(await obs.getBytes('blob.bin'), payload)
    assert.deepEqual(await obs.getBytes('alias2.bin'), new Uint8Array([1, 2, 3]))

    // Chunk-count mismatch throws NatsObjectIntegrityError
    await js.manager.streams.purge(obs.streamName, { filter: `$O.assets.C.${info.nuid}` })
    await assert.rejects(
      () => obs.getBytes('blob.bin'),
      (err: unknown) => err instanceof NatsObjectIntegrityError,
    )

    // seal() updates stream with sealed: true
    const sealed = await obs.seal()
    assert.equal(sealed.config.sealed, true)
    assert.equal(sealed.config.deny_delete, true)
    assert.equal(sealed.config.deny_purge, true)
    assert.equal(sealed.config.allow_rollup_hdrs, false)
  })

  it('supports ADR-32 Services $SRV.PING/INFO/STATS, wildcards, CRLF-safe errors, and reset()', async () => {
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
    math.addEndpoint(
      'wild',
      (msg) => {
        msg.respond(msg.subject)
      },
      { subject: 'ops.*' },
    )
    math.addEndpoint('fail', () => {
      throw new Error('line1\r\nline2')
    })

    const pingReply = await nc.request('$SRV.PING.calc')
    const pingText = pingReply.string()
    assert.ok(pingText.includes('"name":"calc"'))
    assert.ok(pingText.includes('"version":"1.0.0"'))

    const okReply = await nc.request('v1.math.add', '3+7')
    assert.equal(okReply.string(), '10')

    const wildReply = await nc.request('v1.math.ops.mul', '2*5')
    assert.equal(wildReply.string(), 'v1.math.ops.mul')

    const errReply = await nc.request('v1.math.fail', 'bad')
    assert.equal(errReply.headers?.get('Nats-Service-Error'), 'line1  line2')
    assert.equal(errReply.headers?.get('Nats-Service-Error-Code'), '500')

    const stats = svc.stats()
    assert.equal(stats.endpoints.length, 3)
    assert.equal(stats.endpoints[0]?.queue_group, '')
    assert.equal(stats.endpoints[0]?.num_requests, 1)
    assert.equal(stats.endpoints[2]?.num_errors, 1)

    svc.reset()
    const resetStats = svc.stats()
    assert.equal(resetStats.endpoints[0]?.num_requests, 0)
    assert.equal(resetStats.endpoints[2]?.num_errors, 0)
    assert.equal(resetStats.endpoints[2]?.last_error, '')
  })
})
