# hyper-nats API Reference

## Core (`hyper-nats`)

- `connect(opts?: NatsConnectionOptions): Promise<NatsConnection>`
- `NatsConnection`:
  - `publish(subject, payload?, opts?: PublishOptions): void`
  - `subscribe(subject, opts?: SubscribeOptions): AsyncSubscription`
  - `subscribeCallback(subject, handler, opts?: SubscribeOptions): CallbackSubscription`
  - `request(subject, payload?, opts?: RequestOptions): Promise<NatsMsg>`
  - `requestMany(subject, payload?, opts: RequestManyOptions): AsyncGenerator<NatsMsg>`
  - `flush(timeoutMs?: number): Promise<void>`
  - `drain(): Promise<void>`
  - `close(): Promise<void>`
  - `status(): AsyncGenerator<NatsStatusEvent>`
  - `isClosed(): boolean`, `isDraining(): boolean`, `getServer(): string | undefined`, `getServerInfo(): ServerInfo | undefined`
  - `[Symbol.asyncDispose](): Promise<void>`
- `MsgHeaders` / `headers(status?, description?)`: case-insensitive lookup with case-preserving serialization (`get`, `values`, `has`, `set`, `append`, `delete`, `keys`, `entries`, `encode`).
- `NatsParser`, `WireEncoder`, `Nuid`, `parseServerUrl`, `parseServerInfo`, `NKeyPair`, `parseCreds`, `ed25519PublicKeyFromSeed`, `ed25519Sign`, `ed25519Verify`.
- Scanners: `validatePublishSubject`, `validateSubscribeSubject`, `validateQueueGroup`, `validateKvBucket`, `validateKvKey`, `validateKvFilter`, `validateServiceName`, `validateSemver`, `validateHeaderKey`, `validateHeaderValue`.

## JetStream (`hyper-nats/jetstream`)

- `jetstream(nc, opts?: JetStreamOptions): JetStreamClient`
  - `publish(subject, payload?, opts?: JsPublishOptions): Promise<PubAck>`
  - `publishAsync(subject, payload?, opts?: JsPublishOptions): Promise<{ readonly ack: Promise<PubAck> }>`
  - `publishAckPending(): Promise<void>`
  - `batch(): AtomicBatchPublisher` (`add`, `commit`, `discard`)
  - `consumer(stream, name): PullConsumer` (`fetch`, `consume`, `next`, `info`, `delete`)
  - `orderedConsumer(stream, opts?: OrderedConsumerOptions): OrderedConsumer` (`consume`)
  - `directGet(stream, req): Promise<DirectMsg | null>`
- `jetstreamManager(nc, opts?: JetStreamOptions): JetStreamManager`
  - `streams`: `add`, `update`, `info`, `delete`, `purge`, `list`, `find`, `getMessage`, `deleteMessage`, `directGet`, `directGetBatch`
  - `consumers`: `add`, `update`, `info`, `delete`, `list`, `pause`, `resume`
- `JsMsg`: `ack()`, `ackSync(timeoutMs?)`, `nak(delayMs?)`, `working()`, `term(reason?)`, `info`, `seq`, `string()`, `json()`.
- `parseJsAckReply(reply: string): JsMsgInfo` (supports 9-token v1 and 11-token v2 with lossless `timestampNanos: bigint`).

## Key-Value (`hyper-nats/kv`)

- `createBucket(js, bucket, opts?)`, `kv(js, bucket)`, `openBucket(js, bucket)`, `deleteBucket(js, bucket)`
- `KeyValue`: `get`, `getRaw`, `getRevision`, `put`, `create`, `update`, `delete`, `purge`, `keys`, `history`, `watch`, `status`, `[Symbol.asyncDispose]()`.

## Object Store (`hyper-nats/obj`)

- `createObjectStore(js, bucket, opts?)`, `objectStore(js, bucket)`, `deleteObjectStore(js, bucket)`
- `ObjectStore`: `put`, `get`, `getBytes`, `info`, `delete`, `list`, `addLink`, `addBucketLink`, `status`, `[Symbol.asyncDispose]()`.

## Services (`hyper-nats/services`)

- `addService(nc, config: ServiceConfig): Service`
- `Service`: `addGroup`, `addEndpoint`, `ping`, `info`, `stats`, `stop`, `[Symbol.asyncDispose]()`.

## Optional HyperTS Subpaths

- `hyper-nats/realms`: `NatsRealmHandle`, `RealmNatsConfig`
- `hyper-nats/di`: `NATS_CONNECTION`, `NatsModule.forRoot`, `NatsModule.forRootAsync`, `ManagedNatsLifecycle`
- `hyper-nats/schema`: `typedSubject`, `typedRequest`, `typedKv`

## Structured Numeric Error Catalog (`1000-6099`)

| Range | Class | Codes |
| --- | --- | --- |
| `1000-1099` | `NatsConnectionError` | `1001` connect failed, `1002` disconnected, `1003` TLS error, `1004` reconnect buf full, `1005` max reconnects, `1006` invalid config/URL, `1007` auth failed, `1008` draining/closed |
| `2000-2099` | `NatsProtocolError` | `2001` protocol op / control line cap, `2002` invalid syntax, `2003` max payload, `2004` server `-ERR`, `2005` invalid NKey / CRC16 |
| `3000-3099` | `NatsTimeoutError` | `3001` connect timeout, `3002` request/flush timeout, `3003` JetStream timeout, `3004` aborted |
| `4000-4099` | `NatsRequestError` / `NatsSlowConsumerError` | `4002` `503 No Responders`, `4005` slow consumer |
| `4100-4199` | `NatsJetStreamError` | `4101` JetStream API error, `4103` JetStream not enabled, `4104` terminal pull error |
| `5000-5099` | `NatsKvError` / `NatsObjectError` / `NatsObjectIntegrityError` | `5001` KV not found, `5002` KV CAS mismatch, `5003` object not found / link cycle, `5004` SHA-256 integrity mismatch |
| `6000-6099` | `NatsSchemaError` | `6001` encode failed, `6002` invalid JSON, `6003` decode failed |
