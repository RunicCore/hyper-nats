import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { describe, it } from 'node:test'
import {
  connect,
  ERR_ABORTED,
  ERR_CONNECT_TIMEOUT,
  ERR_NO_RESPONDERS,
  ERR_REQUEST_TIMEOUT,
  headers,
  NatsRequestError,
  NatsTimeoutError,
  type NatsTlsConfig,
  type NatsTransport,
  type ParsedServerUrl,
} from '../../src/index.ts'
import { createSeededRandom, MockNatsServer } from './mock-nats.ts'

describe('NatsConnection core pub/sub, request-reply, and drain', () => {
  it('sends CLIENT_VERSION matching package.json#version in CONNECT', async () => {
    const pkgText = readFileSync(new URL('../../package.json', import.meta.url), 'utf8')
    const pkgObj: unknown = JSON.parse(pkgText)
    let pkgVersion = ''
    if (typeof pkgObj === 'object' && pkgObj !== null && 'version' in pkgObj && typeof pkgObj.version === 'string') {
      pkgVersion = pkgObj.version
    }
    assert.equal(pkgVersion, '0.1.0')

    const server = new MockNatsServer(100)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })
    assert.equal(server.connectPayloads.length, 1)
    assert.equal(server.connectPayloads[0]?.version, pkgVersion)
    assert.equal(nc.isConnected(), true)
    assert.equal(nc.connectEpoch, 1)
  })

  it('delivers messages over AsyncSubscription and CallbackSubscription and honors CallbackSubscription signal', async () => {
    const server = new MockNatsServer(101)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
      randomFn: createSeededRandom(1),
    })

    const sub = nc.subscribe('events.>', { max: 2 })
    const cbReceived: string[] = []
    const cbAc = new AbortController()
    const cbSub = nc.subscribeCallback(
      'events.*',
      (msg) => {
        cbReceived.push(`${msg.subject}:${msg.string()}`)
      },
      { signal: cbAc.signal },
    )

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

    // Aborting CallbackSubscription signal closes and unsubscribes it cleanly
    cbAc.abort()
    assert.equal(cbSub.closed, true)
    nc.publish('events.three', 'ignored')
    await nc.flush()
    assert.deepEqual(cbReceived, ['events.one:first', 'events.two:second'])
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

  it('performs deterministic reconnect without double SUB replay and isolates handshake PONG from queued flush()', async () => {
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
    const initialSubsCount = server.subFrames.length

    // Force disconnect of active mock client and fail 1 reconnect attempt
    server.failNextConnects = 1
    const firstClient = Array.from(server.clients)[0]
    assert.ok(firstClient !== undefined)
    firstClient.forceDisconnect()
    await Promise.resolve()

    // Create a new subscription AND queue a flush() + publish while disconnected
    const disconnectedSubReceived: string[] = []
    nc.subscribeCallback('created.while.down', (msg) => {
      disconnectedSubReceived.push(msg.string())
    })
    const queuedFlush = nc.flush(2_000)
    nc.publish('failover.topic', 'buffered-during-drop')
    nc.publish('created.while.down', 'hello-after-up')

    await queuedFlush

    for (let i = 0; i < 40 && (received.length === 0 || disconnectedSubReceived.length === 0); i++) {
      await new Promise((r) => setTimeout(r, 15))
    }

    assert.deepEqual(received, ['buffered-during-drop'])
    assert.deepEqual(disconnectedSubReceived, ['hello-after-up'])
    assert.ok(server.connectCount >= 2)
    assert.ok(nc.connectEpoch >= 2)

    // Verify created.while.down was emitted ONCE after reconnect (not double-replayed)
    const afterSubs = server.subFrames.slice(initialSubsCount)
    const createdWhileDownCount = afterSubs.filter((s) => s.subject === 'created.while.down').length
    assert.equal(createdWhileDownCount, 1)

    await nc.drain()
    assert.equal(nc.isClosed(), true)
  })

  it('ignores stale transport close events from failed seed 1 during connectInitial()', async () => {
    const server = new MockNatsServer(405)
    let delayedCloseFromSeed1: ((hadError: boolean) => void) | undefined
    let attempt = 0

    const factory = async (
      url: ParsedServerUrl,
      tls: NatsTlsConfig,
      timeoutMs: number,
    ): Promise<NatsTransport> => {
      attempt++
      if (attempt === 1) {
        let onCloseFn: ((hadError: boolean) => void) | undefined
        const fakeSeed1: NatsTransport = {
          write: () => true,
          cork: () => {},
          uncork: () => {},
          end: (cb) => cb?.(),
          destroy: () => {
            // Simulate delayed close event firing AFTER seed 2 has already started connecting
            delayedCloseFromSeed1 = onCloseFn
          },
          onData: () => {},
          onClose: (h) => {
            onCloseFn = h
          },
          onError: () => {},
        }
        return fakeSeed1
      }
      return server.createTransportFactory()(url, tls, timeoutMs)
    }

    await using nc = await connect({
      servers: ['nats://127.0.0.1:4221', 'nats://127.0.0.1:4222'],
      noRandomize: true,
      connectTimeoutMs: 40,
      transportFactory: factory,
    })

    // Fire stale close event from seed 1 after seed 2 connected — must be ignored!
    assert.ok(delayedCloseFromSeed1 !== undefined)
    delayedCloseFromSeed1(true)
    await nc.flush()
    assert.equal(nc.isConnected(), true)
    assert.equal(nc.getServer(), '127.0.0.1:4222')
  })

  it('enforces ERR_CONNECT_TIMEOUT (3001) on initial INFO and CONNECT PONG and inherits TLS/creds on bare connect_urls', async () => {
    // 1. Initial INFO timeout -> 3001
    const sInfo = new MockNatsServer(406)
    sInfo.suppressInitialInfo = true
    await assert.rejects(
      () =>
        connect({
          servers: ['nats://127.0.0.1:4222'],
          connectTimeoutMs: 30,
          transportFactory: sInfo.createTransportFactory(),
        }),
      (err: unknown) => err instanceof NatsTimeoutError && err.code === ERR_CONNECT_TIMEOUT,
    )

    // 2. Handshake CONNECT PONG timeout -> 3001
    const sPong = new MockNatsServer(407)
    sPong.suppressPong = true
    await assert.rejects(
      () =>
        connect({
          servers: ['nats://127.0.0.1:4222'],
          connectTimeoutMs: 30,
          transportFactory: sPong.createTransportFactory(),
        }),
      (err: unknown) => err instanceof NatsTimeoutError && err.code === ERR_CONNECT_TIMEOUT,
    )

    // 3. Bare host:port connect_urls inherit tls:// scheme and seed credentials
    const dialed: ParsedServerUrl[] = []
    const sInherit = new MockNatsServer(408)
    sInherit.connectUrls = ['127.0.0.1:4223']
    const baseFactory = sInherit.createTransportFactory()

    const nc = await connect({
      servers: ['tls://alice:secret@127.0.0.1:4222'],
      noRandomize: true,
      tls: { mode: 'off' },
      reconnectTimeWaitMs: 10,
      reconnectJitterMs: 0,
      transportFactory: async (url, tls, timeoutMs) => {
        dialed.push(url)
        return baseFactory(url, tls, timeoutMs)
      },
    })

    const firstClient = Array.from(sInherit.clients)[0]
    assert.ok(firstClient !== undefined)
    firstClient.forceDisconnect()

    for (let i = 0; i < 40 && dialed.length < 2; i++) {
      await new Promise((r) => setTimeout(r, 15))
    }
    assert.equal(dialed.length >= 2, true)
    const discovered = dialed[1]
    assert.ok(discovered !== undefined)
    assert.equal(discovered.host, '127.0.0.1')
    assert.equal(discovered.port, 4223)
    assert.equal(discovered.scheme, 'tls')
    assert.equal(discovered.user, 'alice')
    assert.equal(discovered.pass, 'secret')

    await nc.drain()
  })

  it('coalesces synchronous publish bursts into batched transport writes and isolates pooled receive slabs', async () => {
    const server = new MockNatsServer(409)
    const baseFactory = server.createTransportFactory()
    let writeCalls = 0

    const nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: async (url, tls, timeoutMs) => {
        const inner = await baseFactory(url, tls, timeoutMs)
        const up = inner.upgradeTls
        return {
          write(chunk, cb) {
            writeCalls++
            return inner.write(chunk, cb)
          },
          cork: () => inner.cork(),
          uncork: () => inner.uncork(),
          end: (cb) => inner.end(cb),
          destroy: (err) => inner.destroy(err),
          onData: (h) => inner.onData(h),
          onClose: (h) => inner.onClose(h),
          onError: (h) => inner.onError(h),
          ...(up !== undefined ? { upgradeTls: (t, h, ms) => up.call(inner, t, h, ms) } : {}),
        }
      },
    })

    const sub = nc.subscribe('burst.topic', { max: 50 })
    await nc.flush()
    writeCalls = 0

    for (let i = 0; i < 50; i++) {
      nc.publish('burst.topic', `msg-${i}`)
    }
    await nc.flush()
    // 50 publishes + PING must coalesce into a single transport.write() call
    assert.equal(writeCalls, 1)

    const msgs: Uint8Array[] = []
    for await (const m of sub) {
      msgs.push(m.data)
    }
    assert.equal(msgs.length, 50)
    // Mutating one message's data buffer must not affect sibling messages sharing the receive slab
    const first = msgs[0]
    const second = msgs[1]
    assert.ok(first !== undefined && second !== undefined)
    first[0] = 0
    assert.equal(new TextDecoder().decode(second), 'msg-1')

    await nc.drain()
  })
})
