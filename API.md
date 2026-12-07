# hyper-nats API Reference

Complete symbol-by-symbol reference across all 8 package entrypoints.

---

## 1. Core (`hyper-nats`)

### Connection & Lifecycle

- **`connect(opts?: NatsConnectionOptions): Promise<NatsConnection>`**
  Establishes a NATS connection with optional TLS, authentication, reconnect pool, and ping/pong liveness.
- **`NatsConnectionOptions`**:
  - `servers?: string | readonly string[]` (default `['nats://127.0.0.1:4222']`)
  - `name?: string`
  - `tls?: NatsTlsConfig`
  - `auth?: NatsAuthConfig`
  - `reconnect?: boolean` (default `true`)
  - `maxReconnectAttempts?: number` (default `10`; `-1` for unlimited)
  - `reconnectTimeWaitMs?: number` (default `2000`)
  - `reconnectJitterMs?: number` (default `100`)
  - `pingIntervalMs?: number` (default `120000`)
  - `maxPingsOut?: number` (default `2`)
  - `connectTimeoutMs?: number` (default `10000`)
  - `maxReconnectBufBytes?: number` (default `8 * 1024 * 1024`)
  - `noRandomize?: boolean`
  - `noEcho?: boolean`
  - `inboxPrefix?: string` (default `'_INBOX'`)
  - `transportFactory?: NatsTransportFactory`
  - `randomFn?: () => number`
- **`NatsConnection`**:
  - `publish(subject: string, payload?: string | Uint8Array, opts?: PublishOptions): void`
  - `subscribe(subject: string, opts?: SubscribeOptions): AsyncSubscription`
  - `subscribeCallback(subject: string, handler: MsgCallback, opts?: SubscribeOptions): CallbackSubscription`
  - `request(subject: string, payload?: string | Uint8Array, opts?: RequestOptions): Promise<NatsMsg>`
  - `requestMany(subject: string, payload?: string | Uint8Array, opts: RequestManyOptions): AsyncGenerator<NatsMsg, void, undefined>`
  - `flush(timeoutMs?: number): Promise<void>`
  - `drain(): Promise<void>` — idempotent reply-safe drain
  - `close(): Promise<void>`
  - `status(): AsyncGenerator<NatsStatusEvent, void, undefined>`
  - `isConnected(): boolean`, `isClosed(): boolean`, `isDraining(): boolean`
  - `connectEpoch: number` — monotonically increments on every reconnect
  - `getServer(): string | undefined`, `getServerInfo(): ServerInfo | undefined`
  - `nextNuid(): string`
  - `[Symbol.asyncDispose](): Promise<void>`

```ts
import { connect } from 'hyper-nats'

await using nc = await connect({
  servers: ['tls://localhost:4222'],
  tls: { mode: 'tls-first', verification: 'full', ca: caPem },
  auth: { kind: 'token', token: 'secret-token' },
})
```

### TLS & Auth Configuration

- **`NatsTlsVerification`**: `'full' | 'ca' | 'insecure'`
  - `'full'` (default): validates CA chain and server hostname/SAN identity.
  - `'ca'`: validates CA chain while skipping hostname verification (incompatible with `rejectUnauthorized: false` or custom `checkServerIdentity`).
  - `'insecure'`: skips certificate chain and hostname verification (incompatible with `rejectUnauthorized: true` or custom `checkServerIdentity`).
- **`NatsTlsConfig`**: discriminated union on `mode`:
  - `{ readonly mode: 'off' }`
  - `{ readonly mode: 'auto' | 'starttls' | 'tls-first'; readonly ca?: string; readonly cert?: string; readonly key?: string; readonly servername?: string; readonly verification?: NatsTlsVerification; readonly rejectUnauthorized?: boolean; readonly checkServerIdentity?: TlsCheckServerIdentity }`
- **`validateTlsConfig(tls: NatsTlsConfig): void`** — throws `NatsConnectionError(ERR_INVALID_CONFIG)` on conflicting `verification` / `rejectUnauthorized` / `checkServerIdentity`.
- **`isIpLiteral(host: string): boolean`** — character-level IPv4/IPv6 literal detector (used to avoid invalid RFC 6066 SNI on IP hosts).
- **`NatsAuthConfig`**: discriminated union on `kind`:
  - `{ readonly kind: 'none' }`
  - `{ readonly kind: 'token'; readonly token: string }`
  - `{ readonly kind: 'userpass'; readonly user: string; readonly pass: string }`
  - `{ readonly kind: 'nkey'; readonly seed: string | Uint8Array }`
  - `{ readonly kind: 'jwt'; readonly jwt: string | (() => string | Promise<string>); readonly seed: string | Uint8Array }`
  - `{ readonly kind: 'creds'; readonly creds: string | (() => string | Promise<string>) }`

### Subscriptions, Messages & Headers

- **`PublishOptions`**: `{ readonly reply?: string; readonly headers?: MsgHeaders }`
- **`SubscribeOptions`**: `{ readonly queue?: string; readonly max?: number; readonly maxPendingMsgs?: number; readonly maxPendingBytes?: number; readonly onSlowConsumer?: 'drop-newest' | 'error'; readonly signal?: AbortSignal }`
- **`RequestOptions`**: `{ readonly timeoutMs?: number; readonly headers?: MsgHeaders; readonly signal?: AbortSignal }`
- **`RequestManyStrategy`**: discriminated union `{ readonly kind: 'count'; readonly maxMessages: number } | { readonly kind: 'sentinel' } | { readonly kind: 'jitter'; readonly stallMs: number; readonly maxMessages?: number }`
- **`RequestManyOptions`**: `{ readonly strategy: RequestManyStrategy; readonly maxWaitMs: number; readonly headers?: MsgHeaders; readonly signal?: AbortSignal }`
- **`NatsMsg`**: `subject`, `sid`, `reply`, `data: Uint8Array`, `headers: MsgHeaders | undefined`, `string(): string`, `json(): unknown`, `respond(payload?, opts?): boolean`.
- **`AsyncSubscription`** & **`CallbackSubscription`**: `sid`, `subject`, `queue`, `closed`, `received`, `dropped`, `pending`, `unsubscribe(after?)`, `drain()`, `[Symbol.dispose]()`, `[Symbol.asyncDispose]()`.
- **`MsgHeaders`** & **`headers(status?: number, description?: string): MsgHeaders`**:
  Case-insensitive lookup with case-preserving wire serialization: `status`, `description`, `get(key)`, `values(key)`, `has(key)`, `set(key, value)`, `append(key, value)`, `delete(key)`, `keys()`, `entries()`, `encode()`, `encodeToString()`.
- **`decodeHeaders(buf: Uint8Array, start: number, end: number, decoder: Utf8Decoder): MsgHeaders`**.

### Protocol, Crypto, NKeys & Scanners

- **`NatsParser`** (`feed`, `reset`, `setMaxPayload`), **`WireEncoder`** (`encodeUtf8`, `encodeConnect`, `encodePub`, `encodeHpub`, `encodeSub`, `encodeUnsub`, `encodePing`, `encodePong`), **`Nuid`** (`next()`).
- **`parseServerUrl(raw: string): ParsedServerUrl`**, **`parseServerInfo(json: string): ServerInfo`**.
- **`ed25519PublicKeyFromSeed`**, **`ed25519Sign`**, **`ed25519Verify`**.
- **`NKeyPair`** (`fromSeed`, `getPublicKey`, `sign`, `signNonceBase64Url`, `verify`, `clear`), **`encodeSeed`**, **`decodeSeed`**, **`encodePublicKey`**, **`decodePublicKey`**, **`base32Encode`**, **`base32Decode`**, **`base64UrlEncode`**, **`crc16Xmodem`**, **`parseCreds`**, and prefix constants (`PREFIX_BYTE_SEED`, `PREFIX_BYTE_PRIVATE`, `PREFIX_BYTE_SERVER`, `PREFIX_BYTE_CLUSTER`, `PREFIX_BYTE_OPERATOR`, `PREFIX_BYTE_ACCOUNT`, `PREFIX_BYTE_USER`).
- Character-level validators/scanners: `isValidSubject`, `validateSubject`, `validatePublishSubject`, `validateSubscribeSubject`, `isValidQueueGroup`, `validateQueueGroup`, `isValidKvBucket`, `validateKvBucket`, `isValidKvKey`, `validateKvKey`, `validateKvFilter`, `isValidServiceName`, `validateServiceName`, `isValidSemver`, `validateSemver`, `isValidHeaderKey`, `validateHeaderKey`, `isValidHeaderValue`, `validateHeaderValue`.

---

## 2. JetStream (`hyper-nats/jetstream`)

- **`jetstream(nc: NatsConnection, opts?: JetStreamOptions): JetStreamClient`**
  - `publish(subject, payload?, opts?: JsPublishOptions): Promise<PubAck>`
  - `publishAsync(subject, payload?, opts?: JsPublishOptions): Promise<{ readonly ack: Promise<PubAck> }>`
  - `publishAckPending(): Promise<void>`
  - `batch(): AtomicBatchPublisher` — ADR-50 atomic batch (`add`, `commit`, `discard`; fails fast with `ERR_DISCONNECTED` on mid-batch disconnect)
  - `consumer(stream, name): PullConsumer` — `fetch(opts?)`, `consume(opts?)`, `next(opts?)`, `info()`, `delete()`
  - `orderedConsumer(stream, opts?: OrderedConsumerOptions): OrderedConsumer` — ADR-17 ordered ephemeral pull consumer with heartbeat mismatch & reconnect recovery (`consume(opts?)`)
  - `directGet(stream, req: DirectGetRequest): Promise<DirectMsg | null>`
  - `manager: JetStreamManager`, `connection: NatsConnection`, `apiPrefix: string`, `[Symbol.asyncDispose]()`
- **`jetstreamManager(nc: NatsConnection, opts?: JetStreamOptions): JetStreamManager`**
  - `streams`: `add`, `update`, `info`, `delete`, `purge`, `list`, `find`, `getMessage`, `deleteMessage`, `directGet`, `directGetBatch`
  - `consumers`: `add`, `update`, `info`, `delete`, `list`, `pause`, `resume`
- **`JsMsg`**: `ack()`, `ackSync(timeoutMs?)`, `nak(delayMs?)`, `working()`, `term(reason?)`, `didAck`, `info: JsMsgInfo`, `seq`, `subject`, `data`, `headers`, `string()`, `json()`.
- **`parseJsAckReply(reply: string): JsMsgInfo`** — parses 9-token v1 and 11-token v2 `$JS.ACK.*` subjects with lossless `timestampNanos: bigint`.

```ts
import { jetstream, jetstreamManager } from 'hyper-nats/jetstream'

const jsm = jetstreamManager(nc)
await jsm.streams.add({ name: 'ORDERS', subjects: ['orders.*'], allow_atomic: true })
const js = jetstream(nc)
const batch = js.batch()
batch.add('orders.new', 'item-1')
const ack = await batch.commit('orders.new', 'item-2')
```

---

## 3. Key-Value (`hyper-nats/kv`)

- **`createBucket(js: JetStreamClient, bucket: string, opts?: KvBucketOptions): Promise<KeyValue>`**
- **`kv(js: JetStreamClient, bucket: string): KeyValue`** / **`openBucket(js: JetStreamClient, bucket: string): KeyValue`**
- **`deleteBucket(js: JetStreamClient, bucket: string): Promise<boolean>`**
- **`KeyValue`**:
  - `bucket: string`, `streamName: string` (`KV_<bucket>`)
  - `get(key): Promise<KvEntry | null>` (hides `DEL` and `PURGE` tombstones)
  - `getRaw(key): Promise<KvEntry | null>` (includes `DEL`/`PURGE` tombstones)
  - `getRevision(key, revision): Promise<KvEntry | null>`
  - `put(key, value, opts?: KvPutOptions): Promise<number>`
  - `create(key, value, opts?: KvPutOptions): Promise<number>` (CAS create; ADR-8 create-after-delete supported)
  - `update(key, value, lastRevision, opts?: KvPutOptions): Promise<number>` (CAS update; throws `NatsKvError(ERR_KV_CAS_MISMATCH)` on conflict)
  - `delete(key, opts?: KvDeleteOptions): Promise<number>`
  - `purge(key, opts?: KvDeleteOptions): Promise<number>`
  - `keys(filter?: string): Promise<string[]>`
  - `history(key: string): Promise<KvEntry[]>`
  - `watch(filter?: string, opts?: KvWatchOptions): KvWatcher` (`stop()`, `[Symbol.asyncIterator]()`, `[Symbol.dispose]()`, `[Symbol.asyncDispose]()`)
  - `status(): Promise<StreamInfo>`, `[Symbol.asyncDispose]()`

```ts
import { createBucket } from 'hyper-nats/kv'

await using store = await createBucket(js, 'profiles', { history: 5 })
const rev = await store.create('user.alice', 'v1')
await store.update('user.alice', 'v2', rev)
```

---

## 4. Object Store (`hyper-nats/obj`)

- **`createObjectStore(js: JetStreamClient, bucket: string, opts?: ObjectStoreOptions): Promise<ObjectStore>`**
- **`objectStore(js: JetStreamClient, bucket: string): ObjectStore`**
- **`deleteObjectStore(js: JetStreamClient, bucket: string): Promise<boolean>`**
- **`ObjectStore`**:
  - `bucket: string`, `streamName: string` (`OBJ_<bucket>`)
  - `put(meta: ObjectMeta, data: Uint8Array | AsyncIterable<Uint8Array>): Promise<ObjectInfo>` (preserves `meta.headers`; link-safe overwrite)
  - `get(name: string): AsyncGenerator<Uint8Array, void, undefined>` (verifies chunk count and SHA-256 digest)
  - `getBytes(name: string): Promise<Uint8Array>`
  - `info(name: string, includeDeleted?: boolean): Promise<ObjectInfo | null>` (dereferences links up to 8 hops)
  - `rawInfo(name: string, includeDeleted?: boolean): Promise<ObjectInfo | null>` (reads metadata without dereferencing links)
  - `delete(name: string): Promise<void>` (link-safe tombstone; purges chunks only for non-link objects)
  - `list(): Promise<ObjectInfo[]>`
  - `addLink(name: string, target: ObjectInfo): Promise<ObjectInfo>` (rejects links to links or deleted objects)
  - `addBucketLink(name: string, targetBucket: string): Promise<ObjectInfo>`
  - `seal(): Promise<StreamInfo>` (seals underlying stream with `sealed: true`, `deny_delete: true`, `deny_purge: true`, `allow_rollup_hdrs: false`)
  - `status(): Promise<StreamInfo>`, `[Symbol.asyncDispose]()`

```ts
import { createObjectStore } from 'hyper-nats/obj'

await using obs = await createObjectStore(js, 'releases')
await obs.put({ name: 'v1.bin' }, new Uint8Array([1, 2, 3]))
await obs.seal()
```

---

## 5. Services (`hyper-nats/services`)

- **`addService(nc: NatsConnection, config: ServiceConfig): Service`**
- **`ServiceConfig`**: `{ readonly name: string; readonly version: string; readonly description?: string; readonly metadata?: Readonly<Record<string, string>>; readonly queueGroup?: string }` (defaults `queueGroup` to `'q'`; pass `''` to opt out of queue groups).
- **`Service`**:
  - `name`, `id`, `version`, `description`, `started`
  - `addGroup(prefix: string, queueGroup?: string): ServiceGroup`
  - `addEndpoint(name: string, handler: ServiceHandler, opts?: EndpointOptions): void`
  - `ping(): ServicePingResponse`, `info(): ServiceInfoResponse`, `stats(): ServiceStatsResponse`
  - `reset(): void` — resets `num_requests`, `num_errors`, `last_error`, and `processing_time` across all endpoints
  - `stop(): Promise<void>`, `[Symbol.asyncDispose]()`
- **`ServiceGroup`**: `addGroup(subPrefix, queueGroup?)`, `addEndpoint(name, handler, opts?)`.

```ts
import { addService } from 'hyper-nats/services'

await using svc = addService(nc, { name: 'math', version: '1.0.0' })
svc.addGroup('v1').addEndpoint('add', (msg) => { msg.respond('42') })
svc.reset()
```

---

## 6. Realms (`hyper-nats/realms`)

Optional peer: `@hyperts/threads`. Pure-data configuration safe to freeze across HyperTS realms.

- **`RealmNatsConfig`**, **`RealmNatsAuthConfig`**, **`RealmNatsTlsConfig`** — pure-data subsets of `NatsConnectionOptions` / `NatsAuthConfig` / `NatsTlsConfig` (no closures or function callbacks).
- **`NatsRealmHandle`**:
  - `constructor(config: Shared<RealmNatsConfig> | RealmNatsConfig)`
  - `connect(): Promise<NatsConnection>` — lazily establishes and caches one connection per realm
  - `getConnection(): NatsConnection | undefined`
  - `drain(): Promise<void>`, `close(): Promise<void>`, `[Symbol.asyncDispose]()`

```ts
import { build, freeze, realmLocal } from '@hyperts/threads'
import { NatsRealmHandle, type RealmNatsConfig } from 'hyper-nats/realms'

const cfg = freeze(build((): RealmNatsConfig => ({
  servers: ['nats://127.0.0.1:4222'],
  name: 'worker',
})))
const handle = realmLocal(() => new NatsRealmHandle(cfg))
```

---

## 7. Dependency Injection (`hyper-nats/di`)

Optional peer: `@hyperts/di`.

- **`NATS_CONNECTION`**: `Symbol.for('hyper-nats:connection')`
- **`NATS_DRAIN_TIMEOUT_MS`**: `Symbol.for('hyper-nats:drain-timeout-ms')`
- **`NatsModuleOptions`** (`NatsConnectionOptions & { readonly drainTimeoutMs?: number }`), **`NatsModuleAsyncOptions`**.
- **`NatsModule.forRoot(options?: NatsModuleOptions): DynamicModule`**
- **`NatsModule.forRootAsync(options: NatsModuleAsyncOptions): DynamicModule`**
- **`ManagedNatsLifecycle`** (`implements OnApplicationShutdown`) — drains on shutdown with a bounded `drainTimeoutMs` fallback to `close()`.

```ts
import { start } from '@hyperts/di'
import { type NatsConnection } from 'hyper-nats'
import { NATS_CONNECTION, NatsModule } from 'hyper-nats/di'

const app = await start(NatsModule.forRoot({ servers: ['nats://127.0.0.1:4222'], drainTimeoutMs: 3_000 }))
const nc = app.get<NatsConnection>(NATS_CONNECTION)
await app.close()
```

---

## 8. Schema (`hyper-nats/schema`)

Optional peer: `@hyperts/schema`.

- **`typedSubject<T>(nc: NatsConnection, subject: string, plan?: PlanOf<T>): TypedSubject<T>`**
  - `publish(value: T, opts?: PublishOptions): void`
  - `subscribe(opts?: SubscribeOptions): AsyncGenerator<TypedMsg<T>, void, undefined>` (synchronously registers underlying NATS subscription before returning generator)
  - `subscribeCallback(handler: (msg: TypedMsg<T>) => void | Promise<void>, opts?: SubscribeOptions): CallbackSubscription`
- **`typedRequest<TReq, TRes>(nc: NatsConnection, subject: string, plan?: PlanOf<{ readonly req: TReq; readonly res: TRes }>): TypedRequest<TReq, TRes>`**
  - `request(payload: TReq, opts?: RequestOptions): Promise<TypedMsg<TRes>>`
  - `respond(handler: (req: TypedMsg<TReq>) => TRes | Promise<TRes>, opts?: SubscribeOptions): CallbackSubscription`
- **`typedKv<T>(store: KeyValue, plan?: PlanOf<T>): TypedKv<T>`**
  - `get(key): Promise<TypedKvEntry<T> | null>`, `put(key, value, opts?)`, `create(key, value, opts?)`, `update(key, value, lastRevision, opts?)`, `delete(key, opts?)`, `watch(filter?, opts?)`
- **`TypedMsg<T>`**: `{ readonly value: T; readonly raw: NatsMsg }`
- **`TypedKvEntry<T>`**: `{ readonly value: T; readonly entry: KvEntry }`

```ts
import { typedKv, typedSubject } from 'hyper-nats/schema'

const orders = typedSubject<OrderEvent>(nc, 'orders.new', orderPlan)
const sub = orders.subscribe({ max: 1 })
orders.publish({ id: 'o1', total: 99 })

const kvStore = typedKv<OrderEvent>(bucket, orderPlan)
await kvStore.put('o1', { id: 'o1', total: 99 })
```

---

## 9. Structured Numeric Error Codes (`1000..6099`)

All errors extend `NatsError` with a numeric `readonly code: number`.

| Range | Class | Constants & Meanings |
| --- | --- | --- |
| `1000–1999` | `NatsConnectionError` | `ERR_CONNECT_FAILED` (`1001`), `ERR_DISCONNECTED` (`1002`), `ERR_TLS` (`1003`), `ERR_RECONNECT_BUF_FULL` (`1004`), `ERR_MAX_RECONNECTS` (`1005`), `ERR_INVALID_CONFIG` (`1006`), `ERR_AUTH_FAILED` (`1007`), `ERR_DRAINING_OR_CLOSED` (`1008`) |
| `2000–2999` | `NatsProtocolError` | `ERR_PROTOCOL_OP` (`2001`), `ERR_INVALID_SYNTAX` (`2002`), `ERR_MAX_PAYLOAD` (`2003`), `ERR_SERVER_ERR` (`2004`), `ERR_INVALID_NKEY` (`2005`) |
| `3000–3999` | `NatsTimeoutError` | `ERR_CONNECT_TIMEOUT` (`3001`), `ERR_REQUEST_TIMEOUT` (`3002`), `ERR_JETSTREAM_TIMEOUT` (`3003`), `ERR_ABORTED` (`3004`) |
| `4000–4099` | `NatsRequestError` / `NatsSlowConsumerError` | `ERR_NO_RESPONDERS` (`4002`), `ERR_SLOW_CONSUMER` (`4005`) |
| `4100–4999` | `NatsJetStreamError` | `ERR_JETSTREAM_API` (`4101`), `ERR_JETSTREAM_NOT_ENABLED` (`4103`), `ERR_JETSTREAM_PULL_TERMINAL` (`4104`) |
| `5000–5999` | `NatsKvError` / `NatsObjectError` / `NatsObjectIntegrityError` | `ERR_KV_NOT_FOUND` (`5001`), `ERR_KV_CAS_MISMATCH` (`5002`), `ERR_OBJECT_NOT_FOUND` (`5003`), `ERR_OBJECT_INTEGRITY` (`5004`) |
| `6000–6999` | `NatsSchemaError` | `ERR_SCHEMA_ENCODE` (`6001`), `ERR_SCHEMA_INVALID_JSON` (`6002`), `ERR_SCHEMA_DECODE` (`6003`) |
