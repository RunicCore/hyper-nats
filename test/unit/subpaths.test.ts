import assert from 'node:assert/strict'
import { readdirSync, readFileSync, statSync } from 'node:fs'
import { join } from 'node:path'
import { describe, it } from 'node:test'
import { start } from '@hyperts/di'
import { schemaToPlan, type PlanOf } from '@hyperts/schema'
import {
  ManagedNatsLifecycle,
  NATS_CONNECTION,
  NatsModule,
} from '../../src/di.ts'
import {
  connect,
  ERR_SCHEMA_DECODE,
  ERR_SCHEMA_ENCODE,
  ERR_SCHEMA_INVALID_JSON,
  type NatsConnection,
  NatsSchemaError,
} from '../../src/index.ts'
import { jetstream } from '../../src/jetstream/index.ts'
import { createBucket } from '../../src/kv/index.ts'
import { NatsRealmHandle, type RealmNatsConfig } from '../../src/realms.ts'
import { typedKv, typedRequest, typedSubject } from '../../src/schema.ts'
import { MockNatsServer } from './mock-nats.ts'

interface OrderEvent {
  readonly id: string
  readonly total: number
}

interface CalcReq {
  readonly x: number
}

interface CalcRes {
  readonly doubled: number
}

function collectCoreSourceFiles(dir: string, out: string[]): void {
  const entries = readdirSync(dir)
  for (let i = 0; i < entries.length; i++) {
    const name = entries[i]
    if (name === undefined) continue
    const full = join(dir, name)
    const st = statSync(full)
    if (st.isDirectory()) {
      if (name === 'sys') continue
      collectCoreSourceFiles(full, out)
    } else if (name.endsWith('.ts')) {
      if (name === 'realms.ts' || name === 'di.ts' || name === 'schema.ts') continue
      out.push(full)
    }
  }
}

describe('Optional subpaths (./realms, ./di, ./schema) & core dependency boundary', () => {
  it('enforces zero @hyperts/* or node:* imports in core, jetstream, kv, obj, and services', () => {
    const srcDir = new URL('../../src', import.meta.url).pathname
    const files: string[] = []
    collectCoreSourceFiles(srcDir, files)
    assert.ok(files.length > 0)

    for (let i = 0; i < files.length; i++) {
      const file = files[i]
      if (file === undefined) continue
      const content = readFileSync(file, 'utf8')
      assert.equal(
        content.includes("'@hyperts/") || content.includes('"@hyperts/'),
        false,
        `Core file ${file} must not import @hyperts/*`,
      )
      assert.equal(
        content.includes("'node:") || content.includes('"node:'),
        false,
        `Core file ${file} must not import node:* directly`,
      )
    }
  })

  it('supports ./realms NatsRealmHandle with pure-data RealmNatsConfig', async () => {
    const cfg: RealmNatsConfig = {
      servers: ['nats://127.0.0.1:4222'],
      name: 'realm-worker-1',
      auth: { kind: 'token', token: 'secret' },
      tls: { mode: 'off' },
    }
    const handle = new NatsRealmHandle(cfg)
    assert.equal(handle.getConnection(), undefined)
    await handle.drain()
    await handle.close()
  })

  it('supports ./di NatsModule.forRoot, forRootAsync, and ManagedNatsLifecycle shutdown', async () => {
    const server1 = new MockNatsServer(901)
    const app1 = await start(
      NatsModule.forRoot({
        servers: ['nats://127.0.0.1:4222'],
        transportFactory: server1.createTransportFactory(),
        drainTimeoutMs: 500,
      }),
    )
    const nc1 = app1.get<NatsConnection>(NATS_CONNECTION)
    assert.equal(nc1.isConnected(), true)
    await app1.close()
    assert.equal(nc1.isClosed(), true)

    const server2 = new MockNatsServer(902)
    const app2 = await start(
      NatsModule.forRootAsync({
        drainTimeoutMs: 500,
        useFactory: () => ({
          servers: ['nats://127.0.0.1:4222'],
          transportFactory: server2.createTransportFactory(),
        }),
      }),
    )
    const nc2 = app2.get<NatsConnection>(NATS_CONNECTION)
    assert.equal(nc2.isConnected(), true)
    await app2.close()
    assert.equal(nc2.isClosed(), true)

    // Direct ManagedNatsLifecycle check
    const server3 = new MockNatsServer(903)
    const nc3 = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server3.createTransportFactory(),
    })
    const lifecycle = new ManagedNatsLifecycle(nc3, 200)
    await lifecycle.onApplicationShutdown()
    assert.equal(nc3.isClosed(), true)
  })

  it('supports ./schema typedSubject, typedRequest, and typedKv(store, plan)', async () => {
    const server = new MockNatsServer(904)
    await using nc = await connect({
      servers: ['nats://127.0.0.1:4222'],
      transportFactory: server.createTransportFactory(),
    })

    const orderPlan: PlanOf<OrderEvent> = schemaToPlan({
      type: 'object',
      properties: {
        id: { type: 'string' },
        total: { type: 'number' },
      },
      required: ['id', 'total'],
    })

    // Missing plan throws ERR_SCHEMA_ENCODE
    assert.throws(
      () => typedSubject<OrderEvent>(nc, 'orders.new'),
      (err: unknown) => err instanceof NatsSchemaError && err.code === ERR_SCHEMA_ENCODE,
    )

    // typedSubject publish + subscribe
    const orders = typedSubject<OrderEvent>(nc, 'orders.new', orderPlan)
    const sub = orders.subscribe({ max: 1 })
    orders.publish({ id: 'ord-1', total: 42 })
    const gotOrders: OrderEvent[] = []
    for await (const msg of sub) {
      gotOrders.push(msg.value)
    }
    assert.deepEqual(gotOrders, [{ id: 'ord-1', total: 42 }])

    // Invalid JSON -> ERR_SCHEMA_INVALID_JSON; wrong schema shape -> ERR_SCHEMA_DECODE
    const badJsonSub = orders.subscribe({ max: 1 })
    nc.publish('orders.new', '{not-json')
    await assert.rejects(
      async () => {
        for await (const _m of badJsonSub) {
          // unreachable
        }
      },
      (err: unknown) => err instanceof NatsSchemaError && err.code === ERR_SCHEMA_INVALID_JSON,
    )

    const badShapeSub = orders.subscribe({ max: 1 })
    nc.publish('orders.new', JSON.stringify({ id: 123, total: 'wrong' }))
    await assert.rejects(
      async () => {
        for await (const _m of badShapeSub) {
          // unreachable
        }
      },
      (err: unknown) => err instanceof NatsSchemaError && err.code === ERR_SCHEMA_DECODE,
    )

    // typedRequest with single trailing envelope plan
    const calcPlan: PlanOf<{ readonly req: CalcReq; readonly res: CalcRes }> = schemaToPlan({
      type: 'object',
      properties: {
        req: {
          type: 'object',
          properties: { x: { type: 'number' } },
          required: ['x'],
        },
        res: {
          type: 'object',
          properties: { doubled: { type: 'number' } },
          required: ['doubled'],
        },
      },
      required: ['req', 'res'],
    })
    const calc = typedRequest<CalcReq, CalcRes>(nc, 'calc.double', calcPlan)
    const responder = calc.respond((req) => ({ doubled: req.value.x * 2 }))
    const res = await calc.request({ x: 21 })
    assert.deepEqual(res.value, { doubled: 42 })
    await responder.drain()

    // typedKv(store, plan) (2-arg signature without unused _opts)
    const js = jetstream(nc)
    await using bucket = await createBucket(js, 'typed_orders')
    const tkv = typedKv<OrderEvent>(bucket, orderPlan)
    const rev = await tkv.put('ord.1', { id: 'ord-1', total: 99 })
    assert.equal(rev, 1)
    const fetched = await tkv.get('ord.1')
    assert.deepEqual(fetched?.value, { id: 'ord-1', total: 99 })
  })
})
