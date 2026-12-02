# hyper-nats

Full-featured strict TypeScript NATS 2.11+, JetStream, Key-Value, Object Store, and Services client for HyperTS native binaries and Node.js 24+, with zero third-party runtime dependencies.

## Features

- **Zero-copy wire parser** using `#simd` (`U8x16.findByte`) for `\r\n` control-line and `NATS/1.0` header scanning with synchronous frame dispatch inside `onSocketData`.
- **Instance-owned `WireEncoder`** using `TextEncoder.encodeInto` into a growable scratch buffer.
- **Zero module-level mutable state or heap constants** in core modules (multi-realm safe).
- **Pure-TS RFC 8032 Ed25519**, NKeys Base32 + CRC16-XMODEM, 5/6-dash `.creds` JWT parser, and tagged TLS (`off` / `auto` / `starttls` / `tls-first`).
- **ADR-40 Connection Pool & Reconnect**: shuffled seeds, `connect_urls` discovery, lame-duck mode failover, ordered replay, bounded reconnect buffer, ping/pong liveness, reply-safe idempotent `drain()`, and `[Symbol.asyncDispose]()`.
- **JetStream (`hyper-nats/jetstream`)**: ADR-37 publish / `publishAsync` / `jsm` / Direct Get (ADR-21) / per-pull `consume` / `fetch` / `next`, 9/11-token `$JS.ACK.*` with `bigint` nanos, ADR-17 Ordered Consumers, ADR-43 per-message TTL, and ADR-50 Atomic Batch Publish.
- **Key-Value (`hyper-nats/kv`)**: ADR-8 CRUD, CAS `create` (including create-after-delete) / `update`, `delete`, `purge`, `keys`, `history`, and `watch` with `AbortSignal`.
- **Object Store (`hyper-nats/obj`)**: ADR-20 chunked streaming `put`/`get`, padded/unpadded SHA-256 verification, 0-byte short-circuit, overwrite chunk purge, and link cycle protection.
- **Services (`hyper-nats/services`)**: ADR-32 `$SRV.PING`/`$SRV.INFO`/`$SRV.STATS`, nested groups, `performance.now()` latency stats, and `Nats-Service-Error` headers.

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

const reply = await nc.request('inventory.check', 'sku-42', { timeoutMs: 2000 })
console.log(reply.string())
```

### JetStream & Key-Value

```ts
import { connect } from 'hyper-nats'
import { jetstream, jetstreamManager } from 'hyper-nats/jetstream'
import { createBucket } from 'hyper-nats/kv'

await using nc = await connect({ servers: ['nats://127.0.0.1:4222'] })
const jsm = jetstreamManager(nc)
await jsm.streams.add({ name: 'EVENTS', subjects: ['events.*'] })

await using js = jetstream(nc)
const ack = await js.publish('events.login', 'alice', { msgId: 'login-1' })
console.log(ack.stream, ack.seq)

await using bucket = await createBucket(js, 'sessions')
await bucket.put('alice', 'active')
const entry = await bucket.get('alice')
console.log(entry?.string())
```

### Multi-Realm HyperTS (`hyper-nats/realms`)

```ts
import { build, freeze, realmLocal, serve } from '@hyperts/threads'
import { NatsRealmHandle, type RealmNatsConfig } from 'hyper-nats/realms'

const cfg = freeze(build((): RealmNatsConfig => ({
  servers: ['nats://127.0.0.1:4222'],
  name: 'api-worker',
})))
const nats = realmLocal(() => new NatsRealmHandle(cfg))

await serve({ port: 8080, realms: 4 }, async (req) => {
  const nc = await nats.get().connect()
  const reply = await nc.request('orders.status', await req.text(), { timeoutMs: 2000 })
  return new Response(reply.string())
})
```

## Scripts

- `npm run typecheck` — strict typecheck (`tsconfig.json` + `tsconfig.node.json`)
- `npm run build` — standalone Node `dist/` ESM JS + `.d.ts` build across all 5 standalone entrypoints
- `npm test` — unit tests under Node 24
- `npm run test:conformance` — offline RFC 8032/NKeys, 1-byte TCP fragmentation, header, and scanner conformance suite
