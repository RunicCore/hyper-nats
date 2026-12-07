import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import {
  connect,
  ERR_KV_CAS_MISMATCH,
  headers,
  NatsKvError,
} from '../../src/index.ts'
import { jetstream, jetstreamManager } from '../../src/jetstream/index.ts'
import { createBucket, deleteBucket } from '../../src/kv/index.ts'
import { createObjectStore, deleteObjectStore } from '../../src/obj/index.ts'
import { addService } from '../../src/services/index.ts'

const LIVE = process.env.NATS_INTEGRATION_LIVE === '1'
const NATS_URL = process.env.NATS_URL ?? 'nats://127.0.0.1:14222'

describe('Live NATS 2.11+ Standalone Integration', { skip: !LIVE }, () => {
  it('supports core pub/sub, headers, request/reply, requestMany, and drain', async () => {
    const nc = await connect({ servers: [NATS_URL], name: 'standalone-core' })

    // Pub/Sub + Headers
    const sub = nc.subscribe('live.core.>', { max: 2 })
    const h = headers()
    h.set('X-Trace', 'trace-42')
    nc.publish('live.core.one', 'hello', { headers: h })
    nc.publish('live.core.two', 'world')

    const got: string[] = []
    for await (const msg of sub) {
      got.push(`${msg.subject}:${msg.string()}:${msg.headers?.get('x-trace') ?? ''}`)
    }
    assert.deepEqual(got, ['live.core.one:hello:trace-42', 'live.core.two:world:'])

    // Request/Reply
    const responder = nc.subscribeCallback('live.rpc.echo', (msg) => {
      msg.respond(`echo:${msg.string()}`)
    })
    await nc.flush()
    const reply = await nc.request('live.rpc.echo', 'ping', { timeoutMs: 2_000 })
    assert.equal(reply.string(), 'echo:ping')
    await responder.drain()

    // requestMany (maxMessages strategy)
    const r1 = nc.subscribeCallback('live.scatter', (msg) => {
      msg.respond('worker-1')
    })
    const r2 = nc.subscribeCallback('live.scatter', (msg) => {
      msg.respond('worker-2')
    })
    await nc.flush()
    const replies: string[] = []
    for await (const m of nc.requestMany('live.scatter', 'go', {
      strategy: { kind: 'count', maxMessages: 2 },
      maxWaitMs: 2_000,
    })) {
      replies.push(m.string())
    }
    replies.sort()
    assert.deepEqual(replies, ['worker-1', 'worker-2'])
    await r1.drain()
    await r2.drain()

    await nc.drain()
    assert.equal(nc.isClosed(), true)
  })

  it('supports JetStream streams, publish, dedup, pull consumer, OrderedConsumer, AtomicBatchPublisher, directGet, and directGetBatch', async () => {
    await using nc = await connect({ servers: [NATS_URL], name: 'standalone-js' })
    const jsm = jetstreamManager(nc, { timeoutMs: 5_000 })
    const js = jetstream(nc, { timeoutMs: 5_000 })

    const streamName = `LIVE_ORDERS_${Date.now()}`
    await jsm.streams.add({
      name: streamName,
      subjects: [`${streamName}.*`],
      storage: 'memory',
      allow_direct: true,
      allow_atomic: true,
    })

    try {
      // Publish + dedup
      const ack1 = await js.publish(`${streamName}.a`, 'm1', { msgId: 'dedup-1' })
      assert.equal(ack1.stream, streamName)
      assert.equal(ack1.seq, 1)
      assert.equal(ack1.duplicate, false)

      const ackDup = await js.publish(`${streamName}.a`, 'm1', { msgId: 'dedup-1' })
      assert.equal(ackDup.duplicate, true)

      const p2 = await js.publishAsync(`${streamName}.b`, 'm2')
      const ack2 = await p2.ack
      assert.equal(ack2.seq, 2)
      await js.publishAckPending()

      // AtomicBatchPublisher
      const batch = js.batch()
      batch.add(`${streamName}.c`, 'b1')
      batch.add(`${streamName}.c`, 'b2')
      const batchAck = await batch.commit(`${streamName}.c`, 'b3')
      assert.equal(batchAck.stream, streamName)
      assert.equal(batchAck.batchSize, 3)

      // Pull consumer
      await jsm.consumers.add(streamName, {
        durable_name: 'worker1',
        deliver_policy: 'all',
        ack_policy: 'explicit',
      })
      const consumer = js.consumer(streamName, 'worker1')
      const pulled: string[] = []
      for await (const msg of consumer.fetch({ maxMessages: 5, expiresMs: 2_000 })) {
        pulled.push(`${msg.seq}:${msg.string()}`)
        await msg.ackSync(2_000)
      }
      assert.deepEqual(pulled, ['1:m1', '2:m2', '3:b1', '4:b2', '5:b3'])

      // OrderedConsumer
      const ordered = js.orderedConsumer(streamName)
      const ac = new AbortController()
      const orderedGot: string[] = []
      for await (const msg of ordered.consume({ maxMessages: 5, expiresMs: 2_000, signal: ac.signal })) {
        orderedGot.push(`${msg.seq}:${msg.string()}`)
        if (orderedGot.length === 5) {
          ac.abort()
          break
        }
      }
      assert.deepEqual(orderedGot, ['1:m1', '2:m2', '3:b1', '4:b2', '5:b3'])

      // directGet + directGetBatch
      const d1 = await js.directGet(streamName, { seq: 1 })
      assert.ok(d1 !== null)
      assert.equal(new TextDecoder().decode(d1.data), 'm1')

      const batchDirect: number[] = []
      for await (const dm of jsm.streams.directGetBatch(streamName, { seq: 1, batch: 5 })) {
        batchDirect.push(dm.seq)
      }
      assert.deepEqual(batchDirect, [1, 2, 3, 4, 5])
    } finally {
      await jsm.streams.delete(streamName)
    }
  })

  it('supports Key-Value CRUD, CAS, history, and watch', async () => {
    await using nc = await connect({ servers: [NATS_URL], name: 'standalone-kv' })
    const js = jetstream(nc, { timeoutMs: 5_000 })
    const bucketName = `live_kv_${Date.now()}`
    await using store = await createBucket(js, bucketName, { history: 5, storage: 'memory' })

    try {
      const r1 = await store.create('user.alice', 'v1')
      assert.equal(r1, 1)

      await assert.rejects(
        () => store.create('user.alice', 'v2'),
        (err: unknown) => err instanceof NatsKvError && err.code === ERR_KV_CAS_MISMATCH,
      )

      const r2 = await store.update('user.alice', 'v2', r1)
      assert.equal(r2, 2)
      assert.equal((await store.get('user.alice'))?.string(), 'v2')

      const hist = await store.history('user.alice')
      assert.deepEqual(
        hist.map((e) => `${e.key}:${e.string()}`),
        ['user.alice:v1', 'user.alice:v2'],
      )

      // Watch live update
      const ac = new AbortController()
      const watched: string[] = []
      const watcher = store.watch('user.*', {
        signal: ac.signal,
        onInitialized: () => {
          void store.put('user.bob', 'b1')
        },
      })
      for await (const entry of watcher) {
        watched.push(`${entry.key}:${entry.string()}`)
        if (entry.key === 'user.bob') {
          ac.abort()
          break
        }
      }
      assert.ok(watched.includes('user.alice:v2'))
      assert.ok(watched.includes('user.bob:b1'))

      await store.delete('user.alice')
      assert.equal(await store.get('user.alice'), null)
    } finally {
      await deleteBucket(js, bucketName)
    }
  })

  it('supports Object Store put, get, links, delete, and seal()', async () => {
    await using nc = await connect({ servers: [NATS_URL], name: 'standalone-obj' })
    const js = jetstream(nc, { timeoutMs: 5_000 })
    const bucketName = `live_obj_${Date.now()}`
    await using obs = await createObjectStore(js, bucketName, { storage: 'memory' })

    try {
      const payload = new Uint8Array(200_000)
      for (let i = 0; i < payload.length; i++) payload[i] = (i * 31) & 0xff

      const info = await obs.put(
        { name: 'archive.bin', options: { max_chunk_size: 65_536 } },
        payload,
      )
      assert.equal(info.size, 200_000)
      assert.equal(info.chunks, 4)

      const fetched = await obs.getBytes('archive.bin')
      assert.deepEqual(fetched, payload)

      await obs.addLink('latest.bin', info)
      assert.deepEqual(await obs.getBytes('latest.bin'), payload)

      // Deleting link preserves target
      await obs.delete('latest.bin')
      assert.deepEqual(await obs.getBytes('archive.bin'), payload)

      const sealed = await obs.seal()
      assert.equal(sealed.config.sealed, true)
    } finally {
      await deleteObjectStore(js, bucketName)
    }
  })

  it('supports Services $SRV.PING, $SRV.INFO, $SRV.STATS, endpoints, and reset()', async () => {
    await using nc = await connect({ servers: [NATS_URL], name: 'standalone-svc' })
    await using svc = addService(nc, {
      name: 'live_calc',
      version: '1.2.3',
      description: 'Live calculator service',
    })

    const v1 = svc.addGroup('v1')
    v1.addEndpoint('double', (msg) => {
      const n = Number.parseInt(msg.string(), 10)
      msg.respond(String(n * 2))
    })
    await nc.flush()

    const ping = await nc.request('$SRV.PING.live_calc', undefined, { timeoutMs: 2_000 })
    assert.ok(ping.string().includes('"name":"live_calc"'))

    const info = await nc.request('$SRV.INFO.live_calc', undefined, { timeoutMs: 2_000 })
    assert.ok(info.string().includes('"subject":"v1.double"'))

    const res = await nc.request('v1.double', '21', { timeoutMs: 2_000 })
    assert.equal(res.string(), '42')

    const stats = await nc.request('$SRV.STATS.live_calc', undefined, { timeoutMs: 2_000 })
    assert.ok(stats.string().includes('"num_requests":1'))

    svc.reset()
    assert.equal(svc.stats().endpoints[0]?.num_requests, 0)
  })
})
