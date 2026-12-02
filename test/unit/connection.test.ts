import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import {
  connect,
  ERR_ABORTED,
  ERR_NO_RESPONDERS,
  ERR_REQUEST_TIMEOUT,
  headers,
  NatsRequestError,
  NatsTimeoutError,
} from '../../src/index.ts'
import { createSeededRandom, MockNatsServer } from './mock-nats.ts'

describe('NatsConnection core pub/sub, request-reply, and drain', () => {
  it('delivers messages over AsyncSubscription and CallbackSubscription', async () => {
    const server = new MockNatsServer(101)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
      randomFn: createSeededRandom(1),
    })

    const sub = nc.subscribe('events.>', { max: 2 })
    const cbReceived: string[] = []
    const cbSub = nc.subscribeCallback('events.*', (msg) => {
      cbReceived.push(`${msg.subject}:${msg.string()}`)
    })

    const hdrs = headers()
    hdrs.set('X-Origin', 'unit')
    nc.publish('events.one', 'first', { headers: hdrs })
    nc.publish('events.two', 'second')

    const got: string[] = []
    for await (const msg of sub) {
      got.push(`${msg.subject}:${msg.string()}:${msg.headers?.get('x-origin') ?? ''}`)
    }
    assert.deepEqual(got, ['events.one:first:unit', 'events.two:second:'])

    await nc.flush()
    assert.deepEqual(cbReceived, ['events.one:first', 'events.two:second'])
    await cbSub.drain()
  })

  it('handles muxed request-reply, 503 No Responders, timeout, and AbortSignal', async () => {
    const server = new MockNatsServer(202)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })

    // 503 No Responders
    await assert.rejects(
      () => nc.request('missing.service', 'ping', { timeoutMs: 500 }),
      (err: unknown) => err instanceof NatsRequestError && err.code === ERR_NO_RESPONDERS && err.status === 503,
    )

    // Responder
    const svc = nc.subscribeCallback('math.double', (msg) => {
      const n = Number.parseInt(msg.string(), 10)
      msg.respond(String(n * 2))
    })

    const reply = await nc.request('math.double', '21', { timeoutMs: 1000 })
    assert.equal(reply.string(), '42')

    // AbortSignal
    const ac = new AbortController()
    ac.abort()
    await assert.rejects(
      () => nc.request('math.double', '5', { signal: ac.signal }),
      (err: unknown) => err instanceof NatsTimeoutError && err.code === ERR_ABORTED,
    )

    // Timeout on silent responder
    const silent = nc.subscribeCallback('silent.op', () => {})
    await assert.rejects(
      () => nc.request('silent.op', 'hi', { timeoutMs: 30 }),
      (err: unknown) => err instanceof NatsTimeoutError && err.code === ERR_REQUEST_TIMEOUT,
    )

    await svc.drain()
    await silent.drain()
  })

  it('supports requestMany with count and sentinel strategies', async () => {
    const server = new MockNatsServer(303)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })

    nc.subscribeCallback('scatter.count', (msg) => {
      msg.respond('r1')
      msg.respond('r2')
    })

    const replies: string[] = []
    for await (const r of nc.requestMany('scatter.count', 'go', {
      strategy: { kind: 'count', maxMessages: 2 },
      maxWaitMs: 1000,
    })) {
      replies.push(r.string())
    }
    assert.deepEqual(replies, ['r1', 'r2'])

    nc.subscribeCallback('scatter.sentinel', (msg) => {
      msg.respond('a')
      msg.respond('b')
      msg.respond(new Uint8Array(0))
    })
    const sentinelReplies: string[] = []
    for await (const r of nc.requestMany('scatter.sentinel', 'go', {
      strategy: { kind: 'sentinel' },
      maxWaitMs: 1000,
    })) {
      sentinelReplies.push(r.string())
    }
    assert.deepEqual(sentinelReplies, ['a', 'b'])
  })

  it('performs deterministic reconnect, replays SUBs, and flushes buffered publishes', async () => {
    const server = new MockNatsServer(404)
    server.connectUrls = ['nats://127.0.0.1:4223']

    const nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      noRandomize: true,
      reconnectTimeWaitMs: 10,
      reconnectJitterMs: 5,
      transportFactory: server.createTransportFactory(),
      randomFn: createSeededRandom(99),
    })

    const received: string[] = []
    nc.subscribeCallback('failover.topic', (msg) => {
      received.push(msg.string())
    })
    await nc.flush()

    // Force disconnect of active mock client and fail 1 reconnect attempt
    server.failNextConnects = 1
    const firstClient = Array.from(server.clients)[0]
    assert.ok(firstClient !== undefined)
    firstClient.forceDisconnect()
    await Promise.resolve()

    // Publish while disconnected -> enters reconnectBuf
    nc.publish('failover.topic', 'buffered-during-drop')

    // Wait for reconnect and replay
    for (let i = 0; i < 40 && received.length === 0; i++) {
      await new Promise((r) => setTimeout(r, 15))
    }

    assert.deepEqual(received, ['buffered-during-drop'])
    assert.ok(server.connectCount >= 2)
    await nc.drain()
    assert.equal(nc.isClosed(), true)
  })
})
