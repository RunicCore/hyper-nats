# hyper-nats

Full-featured strict TypeScript NATS 2.11+, JetStream, Key-Value, Object Store, and Services client for **Node.js 24+** and **HyperTS native binaries**, with **zero runtime dependencies**.

## Installation

```bash
npm install hyper-nats
```

All 5 core entrypoints (`hyper-nats`, `hyper-nats/jetstream`, `hyper-nats/kv`, `hyper-nats/obj`, `hyper-nats/services`) work out of the box in plain Node.js 24+ with zero third-party or `@hyperts/*` packages installed. Optional HyperTS integrations live under `./realms`, `./di`, and `./schema` as optional peer dependencies.

## Features

- **Zero-copy wire parser** using `#simd` (`U8x16.findByte`) for `\r\n` control-line and `NATS/1.0` header scanning with synchronous frame dispatch inside `onSocketData`.
- **Instance-owned `WireEncoder`** using `TextEncoder.encodeInto` into a growable scratch buffer.
- **Zero module-level mutable state or heap constants** in core modules (multi-realm safe).
- **Pure-TS RFC 8032 Ed25519**, NKeys Base32 + CRC16-XMODEM, 5/6-dash `.creds` JWT parser, and tagged TLS (`off` / `auto` / `starttls` / `tls-first`) with explicit `NatsTlsVerification` (`'full' | 'ca' | 'insecure'`).
- **ADR-40 Connection Pool & Reconnect**: shuffled seeds, `connect_urls` discovery, lame-duck mode failover, ordered replay, bounded reconnect buffer, ping/pong liveness, reply-safe idempotent `drain()`, and `[Symbol.asyncDispose]()`.
- **JetStream (`hyper-nats/jetstream`)**: ADR-37 publish / `publishAsync` / `jsm` / Direct Get & Direct Get Batch (ADR-21) / per-pull `consume` / `fetch` / `next`, 9/11-token `$JS.ACK.*` with `bigint` nanos, ADR-17 Ordered Consumers, ADR-43 per-message TTL, and ADR-50 Atomic Batch Publish.
- **Key-Value (`hyper-nats/kv`)**: ADR-8 CRUD, CAS `create` (including create-after-delete) / `update`, `delete`, `purge`, `keys`, `history`, and `watch` with `onInitialized` and `AbortSignal`.
- **Object Store (`hyper-nats/obj`)**: ADR-20 chunked streaming `put`/`get`/`getBytes`, padded/unpadded SHA-256 verification, 0-byte short-circuit, link-safe `rawInfo`/`delete`/overwrite, link cycle protection, and `seal()`.
- **Services (`hyper-nats/services`)**: ADR-32 `$SRV.PING`/`$SRV.INFO`/`$SRV.STATS`, nested groups, `performance.now()` latency stats, `reset()`, and CRLF-safe `Nats-Service-Error` headers.

## Runtime Compatibility Matrix

| Entrypoint | Plain Node.js 24+ (no `@hyperts/*`) | HyperTS Native | Notes |
| --- | --- | --- | --- |
| `hyper-nats` | Yes | Yes | Zero runtime dependencies |
| `hyper-nats/jetstream` | Yes | Yes | Zero runtime dependencies |
| `hyper-nats/kv` | Yes | Yes | Zero runtime dependencies |
| `hyper-nats/obj` | Yes | Yes | Zero runtime dependencies |
| `hyper-nats/services` | Yes | Yes | Zero runtime dependencies |
| `hyper-nats/realms` | HyperTS only | Yes | Optional peer `@hyperts/threads` |
| `hyper-nats/di` | Requires `@hyperts/di` | Yes | Optional peer `@hyperts/di` |
| `hyper-nats/schema` | Requires `@hyperts/schema` + explicit `plan` | Yes (auto `plan`) | Optional peer `@hyperts/schema` |

## Quick Start

### Core Pub/Sub & Request-Reply

```ts
import { connect, headers } from 'hyper-nats'

await using nc = await connect({ servers: ['nats://127.0.0.1:4222'] })

const sub = nc.subscribe('orders.*', { max: 1 })
const h = headers()
h.set('X-Trace', 'abc-123')
nc.publish('orders.created', JSON.stringify({ id: 1 }), { headers: h })

for await (const msg of sub) {
  console.log(msg.subject, msg.string(), msg.headers?.get('x-trace'))
}

const reply = await nc.request('inventory.check', 'sku-42', { timeoutMs: 2_000 })
console.log(reply.string())
```

### JetStream

```ts
import { connect } from 'hyper-nats'
import { jetstream, jetstreamManager } from 'hyper-nats/jetstream'

await using nc = await connect({ servers: ['nats://127.0.0.1:4222'] })
const jsm = jetstreamManager(nc)
await jsm.streams.add({ name: 'EVENTS', subjects: ['events.*'], allow_direct: true })

await using js = jetstream(nc)
const ack = await js.publish('events.login', 'alice', { msgId: 'login-1' })
console.log(ack.stream, ack.seq)

await jsm.consumers.add('EVENTS', {
  durable_name: 'worker',
  deliver_policy: 'all',
  ack_policy: 'explicit',
})
const consumer = js.consumer('EVENTS', 'worker')
for await (const msg of consumer.fetch({ maxMessages: 10, expiresMs: 2_000 })) {
  console.log(msg.seq, msg.string())
  await msg.ackSync()
}
```

### Key-Value Store

```ts
import { connect } from 'hyper-nats'
import { jetstream } from 'hyper-nats/jetstream'
import { createBucket } from 'hyper-nats/kv'

await using nc = await connect({ servers: ['nats://127.0.0.1:4222'] })
const js = jetstream(nc)
await using store = await createBucket(js, 'sessions', { history: 5 })

const rev = await store.create('user.alice', 'active')
await store.update('user.alice', 'idle', rev)
const entry = await store.get('user.alice')
console.log(entry?.string(), await store.history('user.alice'))
```

### Object Store

```ts
import { connect } from 'hyper-nats'
import { jetstream } from 'hyper-nats/jetstream'
import { createObjectStore } from 'hyper-nats/obj'

await using nc = await connect({ servers: ['nats://127.0.0.1:4222'] })
const js = jetstream(nc)
await using obs = await createObjectStore(js, 'assets')

const info = await obs.put({ name: 'logo.bin' }, new Uint8Array([1, 2, 3, 4]))
await obs.addLink('latest-logo.bin', info)
const bytes = await obs.getBytes('latest-logo.bin')
console.log(bytes.length)
```

### Services (ADR-32 Microservices)

```ts
import { connect } from 'hyper-nats'
import { addService } from 'hyper-nats/services'

await using nc = await connect({ servers: ['nats://127.0.0.1:4222'] })
await using svc = addService(nc, {
  name: 'calculator',
  version: '1.0.0',
  description: 'Arithmetic microservice',
})

const v1 = svc.addGroup('v1')
v1.addEndpoint('double', (msg) => {
  const n = Number.parseInt(msg.string(), 10)
  msg.respond(String(n * 2))
})

const res = await nc.request('v1.double', '21', { timeoutMs: 2_000 })
console.log(res.string()) // "42"
```

### Optional HyperTS Integrations (`./realms`, `./di`, `./schema`)

```ts
import { start } from '@hyperts/di'
import { schemaToPlan, type PlanOf } from '@hyperts/schema'
import { build, freeze, realmLocal, serve } from '@hyperts/threads'
import { type NatsConnection } from 'hyper-nats'
import { NATS_CONNECTION, NatsModule } from 'hyper-nats/di'
import { jetstream } from 'hyper-nats/jetstream'
import { createBucket } from 'hyper-nats/kv'
import { NatsRealmHandle, type RealmNatsConfig } from 'hyper-nats/realms'
import { typedKv, typedSubject } from 'hyper-nats/schema'

// 1. Multi-realm HyperTS server (./realms)
const cfg = freeze(build((): RealmNatsConfig => ({
  servers: ['nats://127.0.0.1:4222'],
  name: 'api-worker',
})))
const nats = realmLocal(() => new NatsRealmHandle(cfg))

await serve({ port: 8080, realms: 4 }, async (req) => {
  const nc = await nats.get().connect()
  const reply = await nc.request('orders.status', await req.text(), { timeoutMs: 2_000 })
  return new Response(reply.string())
})

// 2. Dependency Injection (./di) + Typed Schema (./schema)
interface OrderEvent {
  readonly id: string
  readonly total: number
}

const app = await start(NatsModule.forRoot({ servers: ['nats://127.0.0.1:4222'] }))
const nc = app.get<NatsConnection>(NATS_CONNECTION)
const orderPlan: PlanOf<OrderEvent> = schemaToPlan({
  type: 'object',
  properties: { id: { type: 'string' }, total: { type: 'number' } },
  required: ['id', 'total'],
})

const orders = typedSubject<OrderEvent>(nc, 'orders.new', orderPlan)
orders.publish({ id: 'ord-1', total: 42 })

const store = await createBucket(jetstream(nc), 'orders_kv')
const tkv = typedKv<OrderEvent>(store, orderPlan)
await tkv.put('ord-1', { id: 'ord-1', total: 42 })
await app.close()
```

## Benchmarks

Measured head-to-head against `@nats-io/{transport-node,jetstream,kv}` (`3.5.0`) on the same live Docker NATS `2.12` JetStream container (`nats:2.12-alpine -js`, Apple Silicon macOS, Node.js `v24.21.0`, HyperTS `--release`, machine load `{2.59, 2.77, 2.62}` → `{3.11, 2.87, 2.66}`):

| Workload | `@nats-io/*` `3.5.0` (Node 24) | `hyper-nats` (Node 24) | `hyper-nats` (HyperTS Native `--release`) |
| --- | ---: | ---: | ---: |
| **Core PUB/SUB (64B, 10,000 ops)** | 23.1 ms *(432,739 ops/s)* | **20.8 ms** *(480,451 ops/s, **1.11x**)* | 21.9 ms *(456,061 ops/s, **1.05x**)* |
| **Core 100-msg Batch (64B, 10,000 ops)** | 39.8 ms *(251,496 ops/s)* | **32.2 ms** *(310,877 ops/s, **1.24x**)* | 32.6 ms *(306,671 ops/s, **1.22x**)* |
| **Core Request/Reply (64B, 2,000 ops)** | 699.6 ms *(2,859 ops/s)* | 666.8 ms *(2,999 ops/s, **1.05x**)* | **651.9 ms** *(3,068 ops/s, **1.07x**)* |
| **JetStream Publish (64B, 1,000 ops)** | **163.5 ms** *(6,115 ops/s)* | 168.6 ms *(5,933 ops/s)* | 164.1 ms *(6,094 ops/s)* |
| **KV Put (64B, 500 ops)** | **80.9 ms** *(6,179 ops/s)* | 84.8 ms *(5,894 ops/s)* | 85.9 ms *(5,819 ops/s)* |
| **KV Get (64B, 500 ops)** | **82.2 ms** *(6,081 ops/s)* | 89.6 ms *(5,580 ops/s)* | 84.7 ms *(5,900 ops/s)* |
| **Total wall time** (`/usr/bin/time -p`) | 1.20 s | **1.15 s** *(**1.04x**)* | 1.59 s |
| **Total client CPU (user + sys)** | 0.32 s + 0.08 s = **0.40 s** | 0.30 s + 0.07 s = **0.37 s** | **0.06 s + 0.06 s = 0.12 s** *(**5.3x** less user CPU, **3.3x** less total CPU than `@nats-io/*`)* |

Benchmark scripts under `bench/`:
- `bench/bench.ts` — shared strict-TS benchmark runner (`runBenchmarks(url, label)`)
- `bench/bench-node.ts` — Node.js 24 entrypoint (`NATS_URL=nats://127.0.0.1:14222 node bench/bench-node.ts`)
- `bench/bench-native.ts` — HyperTS native binary entrypoint
- `bench/bench-nats-core.mjs` — `@nats-io/transport-node` baseline on identical core workloads for head-to-head comparison

Start a local JetStream server (`docker run --rm -p 14222:4222 nats:2.12-alpine -js`) and run:

```bash
NATS_URL=nats://127.0.0.1:14222 node bench/bench-node.ts
NATS_URL=nats://127.0.0.1:14222 node bench/bench-nats-core.mjs
```

## Documentation & Scripts

- Full symbol-by-symbol reference: [`API.md`](./API.md)
- `npm run build:core` — zero-peer Node `dist/` ESM JS + `.d.ts` build across the 5 standalone entrypoints
- `npm run build` — full Node `dist/` ESM JS + `.d.ts` build across all 8 entrypoints
- `npm run typecheck` — strict typecheck (`tsconfig.json` + `tsconfig.node.json`)
- `npm test` — unit tests under Node 24
- `npm run test:conformance` — offline RFC 8032/NKeys, 1-byte TCP fragmentation, header, and scanner conformance suite
- `npm run test:integration` — live Docker NATS 2.11+ standalone and 3-node Raft cluster suites
- `npm run verify:pack` — clean-room `npm pack` + `NodeNext` typecheck verification

## License

MIT — see [`LICENSE`](./LICENSE).
