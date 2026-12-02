import type { NatsConnection } from '../connection/connection.ts'
import type { NatsMsg } from '../connection/subscription.ts'
import {
  ERR_ABORTED,
  ERR_JETSTREAM_API,
  ERR_JETSTREAM_NOT_ENABLED,
  ERR_JETSTREAM_PULL_TERMINAL,
  ERR_JETSTREAM_TIMEOUT,
  ERR_NO_RESPONDERS,
  NatsJetStreamError,
  NatsRequestError,
  NatsTimeoutError,
} from '../errors.ts'
import { MsgHeaders } from '../protocol/headers.ts'
import { readArray, readBoolean, readNumber, readString } from '../protocol/json.ts'
import { JsMsg, type JsMsgInfo, parseJsAckReply } from './ack.ts'
import {
  type BatchPubAck,
  type ConsumeOptions,
  type ConsumerConfig,
  type ConsumerInfo,
  type DirectMsg,
  type FetchOptions,
  type JetStreamOptions,
  type JsPublishOptions,
  type OrderedConsumerOptions,
  parseBatchPubAck,
  parseConsumerInfo,
  parseConsumerInfoMap,
  parseDirectMsg,
  parseJsJsonResponse,
  parseObjectArray,
  parsePubAck,
  parseStreamInfo,
  parseStreamInfoMap,
  type PubAck,
  resolveApiPrefix,
  type StreamConfig,
  type StreamInfo,
} from './types.ts'

export { JsMsg, type JsMsgInfo, parseJsAckReply } from './ack.ts'
export {
  type BatchPubAck,
  type ConsumeOptions,
  type ConsumerConfig,
  type ConsumerInfo,
  type DirectMsg,
  type FetchOptions,
  type JetStreamOptions,
  type JsPublishOptions,
  type OrderedConsumerOptions,
  type PubAck,
  type StreamConfig,
  type StreamInfo,
  type StreamState,
} from './types.ts'

const DEFAULT_JS_TIMEOUT_MS = 5_000
const DEFAULT_MAX_ACK_PENDING = 1_000
const DEFAULT_PULL_EXPIRES_MS = 30_000
const DEFAULT_PULL_BATCH = 100

function isTerminalPullStatus(status: number, desc: string): boolean {
  if (status === 404) return true
  if (status === 409) {
    const lower = desc.toLowerCase()
    if (
      lower.includes('consumer deleted') ||
      lower.includes('message size exceeds maxbytes') ||
      lower.includes('consumer is push based')
    ) {
      return true
    }
  }
  return false
}

function copyHeaders(src?: MsgHeaders): MsgHeaders {
  const out = new MsgHeaders()
  if (src === undefined) return out
  const entries = src.entries()
  for (let i = 0; i < entries.length; i++) {
    const entry = entries[i]
    if (entry === undefined) continue
    const key = entry[0]
    const vals = entry[1]
    for (let j = 0; j < vals.length; j++) {
      const v = vals[j]
      if (v !== undefined) out.append(key, v)
    }
  }
  return out
}

export interface DirectGetRequest {
  readonly seq?: number
  readonly last_by_subj?: string
  readonly next_by_subj?: string
}

export interface DirectGetBatchRequest {
  readonly batch?: number
  readonly seq?: number
  readonly next_by_subj?: string
  readonly multi_last?: readonly string[]
  readonly max_bytes?: number
}

export interface StreamPurgeOptions {
  readonly filter?: string
  readonly seq?: number
  readonly keep?: number
}

export interface StreamPurgeResponse {
  readonly success: boolean
  readonly purged: number
}

export class StreamsApi {
  private readonly nc: NatsConnection
  private readonly prefix: string
  private readonly timeoutMs: number

  constructor(nc: NatsConnection, prefix: string, timeoutMs: number) {
    this.nc = nc
    this.prefix = prefix
    this.timeoutMs = timeoutMs
  }

  private async apiRequest(subject: string, payload?: string): Promise<Map<string, unknown>> {
    try {
      const reply = await this.nc.request(subject, payload ?? '{}', { timeoutMs: this.timeoutMs })
      return parseJsJsonResponse(reply.string())
    } catch (err) {
      if (err instanceof NatsRequestError && err.code === ERR_NO_RESPONDERS) {
        throw new NatsJetStreamError(
          ERR_JETSTREAM_NOT_ENABLED,
          503,
          10039,
          'JetStream is not enabled for this account',
          { cause: err },
        )
      }
      throw err
    }
  }

  async add(config: StreamConfig): Promise<StreamInfo> {
    const map = await this.apiRequest(
      `${this.prefix}.STREAM.CREATE.${config.name}`,
      JSON.stringify(config),
    )
    return parseStreamInfoMap(map)
  }

  async update(name: string, config: StreamConfig): Promise<StreamInfo> {
    const map = await this.apiRequest(
      `${this.prefix}.STREAM.UPDATE.${name}`,
      JSON.stringify(config),
    )
    return parseStreamInfoMap(map)
  }

  async info(name: string): Promise<StreamInfo> {
    const map = await this.apiRequest(`${this.prefix}.STREAM.INFO.${name}`)
    return parseStreamInfoMap(map)
  }

  async delete(name: string): Promise<boolean> {
    const map = await this.apiRequest(`${this.prefix}.STREAM.DELETE.${name}`)
    return readBoolean(map, 'success') ?? false
  }

  async purge(name: string, opts?: StreamPurgeOptions): Promise<StreamPurgeResponse> {
    const map = await this.apiRequest(
      `${this.prefix}.STREAM.PURGE.${name}`,
      opts !== undefined ? JSON.stringify(opts) : '{}',
    )
    return {
      success: readBoolean(map, 'success') ?? false,
      purged: readNumber(map, 'purged') ?? 0,
    }
  }

  async list(): Promise<StreamInfo[]> {
    const map = await this.apiRequest(`${this.prefix}.STREAM.LIST`)
    const streams = parseObjectArray(readArray(map, 'streams'))
    return streams.map((s) => parseStreamInfoMap(s))
  }

  async find(subject: string): Promise<string> {
    const map = await this.apiRequest(
      `${this.prefix}.STREAM.NAMES`,
      JSON.stringify({ subject }),
    )
    const names = readArray(map, 'streams')
    if (names !== undefined && names.length > 0 && typeof names[0] === 'string') {
      return names[0]
    }
    throw new NatsJetStreamError(
      ERR_JETSTREAM_API,
      404,
      10059,
      `No stream found matching subject "${subject}"`,
    )
  }

  async getMessage(stream: string, req: DirectGetRequest): Promise<DirectMsg | null> {
    const map = await this.apiRequest(
      `${this.prefix}.STREAM.MSG.GET.${stream}`,
      JSON.stringify(req),
    )
    const msgMap = map.get('message')
    if (msgMap === undefined || msgMap === null) return null
    const parsed = parseObjectArray([msgMap])[0]
    if (parsed === undefined) return null
    const subj = readString(parsed, 'subject') ?? ''
    const seq = readNumber(parsed, 'seq') ?? 0
    const time = readString(parsed, 'time') ?? ''
    const dataB64 = readString(parsed, 'data') ?? ''
    const data = dataB64.length > 0 ? decodeBase64(dataB64) : new Uint8Array(0)
    const hdrs = new MsgHeaders()
    return { stream, seq, subject: subj, time, data, headers: hdrs }
  }

  async deleteMessage(stream: string, seq: number, erase = true): Promise<boolean> {
    const map = await this.apiRequest(
      `${this.prefix}.STREAM.MSG.DELETE.${stream}`,
      JSON.stringify({ seq, no_erase: !erase }),
    )
    return readBoolean(map, 'success') ?? false
  }

  async directGet(stream: string, req: DirectGetRequest): Promise<DirectMsg | null> {
    const subject =
      req.last_by_subj !== undefined && req.seq === undefined && req.next_by_subj === undefined
        ? `${this.prefix}.DIRECT.GET.${stream}.${req.last_by_subj}`
        : `${this.prefix}.DIRECT.GET.${stream}`
    const payload =
      req.last_by_subj !== undefined && req.seq === undefined && req.next_by_subj === undefined
        ? undefined
        : JSON.stringify(req)
    const reply = await this.nc.request(subject, payload, { timeoutMs: this.timeoutMs })
    return parseDirectMsg(reply)
  }

  async *directGetBatch(
    stream: string,
    req: DirectGetBatchRequest,
    signal?: AbortSignal,
  ): AsyncGenerator<DirectMsg, void, undefined> {
    const inbox = `_INBOX.${this.nc.nextNuid()}`
    const sub = this.nc.subscribe(inbox, { signal })
    const timer = setTimeout(() => sub.unsubscribe(), this.timeoutMs)
    try {
      this.nc.publish(`${this.prefix}.DIRECT.GET.${stream}`, JSON.stringify(req), {
        reply: inbox,
      })
      for await (const msg of sub) {
        const status = msg.headers?.status
        if (status === 204 || status === 404) {
          break
        }
        const direct = parseDirectMsg(msg)
        if (direct !== null) {
          yield direct
        }
      }
    } finally {
      clearTimeout(timer)
      sub.unsubscribe()
    }
  }
}

export class ConsumersApi {
  private readonly nc: NatsConnection
  private readonly prefix: string
  private readonly timeoutMs: number

  constructor(nc: NatsConnection, prefix: string, timeoutMs: number) {
    this.nc = nc
    this.prefix = prefix
    this.timeoutMs = timeoutMs
  }

  private async apiRequest(subject: string, payload?: string): Promise<Map<string, unknown>> {
    try {
      const reply = await this.nc.request(subject, payload ?? '{}', { timeoutMs: this.timeoutMs })
      return parseJsJsonResponse(reply.string())
    } catch (err) {
      if (err instanceof NatsRequestError && err.code === ERR_NO_RESPONDERS) {
        throw new NatsJetStreamError(
          ERR_JETSTREAM_NOT_ENABLED,
          503,
          10039,
          'JetStream is not enabled for this account',
          { cause: err },
        )
      }
      throw err
    }
  }

  async add(stream: string, config: ConsumerConfig): Promise<ConsumerInfo> {
    const consumerName = config.name ?? config.durable_name
    const subject =
      consumerName !== undefined
        ? `${this.prefix}.CONSUMER.CREATE.${stream}.${consumerName}`
        : `${this.prefix}.CONSUMER.CREATE.${stream}`
    const map = await this.apiRequest(subject, JSON.stringify({ stream_name: stream, config }))
    return parseConsumerInfoMap(map)
  }

  async update(stream: string, name: string, config: ConsumerConfig): Promise<ConsumerInfo> {
    const map = await this.apiRequest(
      `${this.prefix}.CONSUMER.CREATE.${stream}.${name}`,
      JSON.stringify({ stream_name: stream, config, action: 'update' }),
    )
    return parseConsumerInfoMap(map)
  }

  async info(stream: string, name: string): Promise<ConsumerInfo> {
    const map = await this.apiRequest(`${this.prefix}.CONSUMER.INFO.${stream}.${name}`)
    return parseConsumerInfoMap(map)
  }

  async delete(stream: string, name: string): Promise<boolean> {
    const map = await this.apiRequest(`${this.prefix}.CONSUMER.DELETE.${stream}.${name}`)
    return readBoolean(map, 'success') ?? false
  }

  async list(stream: string): Promise<ConsumerInfo[]> {
    const map = await this.apiRequest(`${this.prefix}.CONSUMER.LIST.${stream}`)
    const items = parseObjectArray(readArray(map, 'consumers'))
    return items.map((c) => parseConsumerInfoMap(c))
  }

  async pause(stream: string, name: string, pauseUntil?: Date): Promise<boolean> {
    const body = pauseUntil !== undefined ? JSON.stringify({ pause_until: pauseUntil.toISOString() }) : '{}'
    const map = await this.apiRequest(`${this.prefix}.CONSUMER.PAUSE.${stream}.${name}`, body)
    return readBoolean(map, 'paused') ?? false
  }

  async resume(stream: string, name: string): Promise<boolean> {
    const map = await this.apiRequest(`${this.prefix}.CONSUMER.PAUSE.${stream}.${name}`, '{}')
    return !(readBoolean(map, 'paused') ?? false)
  }
}

export class JetStreamManager {
  readonly streams: StreamsApi
  readonly consumers: ConsumersApi

  constructor(nc: NatsConnection, opts?: JetStreamOptions) {
    const prefix = resolveApiPrefix(opts)
    const timeoutMs = opts?.timeoutMs ?? DEFAULT_JS_TIMEOUT_MS
    this.streams = new StreamsApi(nc, prefix, timeoutMs)
    this.consumers = new ConsumersApi(nc, prefix, timeoutMs)
  }
}

interface PullBalance {
  remainingMsgs: number
  remainingBytes: number
  closed: boolean
}

export class PullConsumer {
  readonly stream: string
  readonly name: string
  private readonly nc: NatsConnection
  private readonly prefix: string
  private readonly timeoutMs: number
  private readonly consumersApi: ConsumersApi

  constructor(
    nc: NatsConnection,
    stream: string,
    name: string,
    prefix: string,
    timeoutMs: number,
  ) {
    this.nc = nc
    this.stream = stream
    this.name = name
    this.prefix = prefix
    this.timeoutMs = timeoutMs
    this.consumersApi = new ConsumersApi(nc, prefix, timeoutMs)
  }

  info(): Promise<ConsumerInfo> {
    return this.consumersApi.info(this.stream, this.name)
  }

  delete(): Promise<boolean> {
    return this.consumersApi.delete(this.stream, this.name)
  }

  async next(opts: { readonly expiresMs?: number; readonly signal?: AbortSignal } = {}): Promise<JsMsg | null> {
    for await (const msg of this.fetch({
      maxMessages: 1,
      expiresMs: opts.expiresMs ?? this.timeoutMs,
      signal: opts.signal,
    })) {
      return msg
    }
    return null
  }

  async *fetch(opts: FetchOptions = {}): AsyncGenerator<JsMsg, void, undefined> {
    const maxMessages = opts.maxMessages ?? DEFAULT_PULL_BATCH
    const expiresMs = opts.expiresMs ?? DEFAULT_PULL_EXPIRES_MS
    const inbox = `_INBOX.${this.nc.nextNuid()}`
    const sub = this.nc.subscribe(inbox, { signal: opts.signal })
    const pullSubject = `${this.prefix}.CONSUMER.MSG.NEXT.${this.stream}.${this.name}`

    const reqObj: Record<string, number> = {
      batch: maxMessages,
      expires: expiresMs * 1_000_000,
    }
    if (opts.maxBytes !== undefined && opts.maxBytes > 0) {
      reqObj.max_bytes = opts.maxBytes
    }
    if (opts.idleHeartbeatMs !== undefined && opts.idleHeartbeatMs > 0) {
      reqObj.idle_heartbeat = opts.idleHeartbeatMs * 1_000_000
    }

    const guardTimer = setTimeout(() => sub.unsubscribe(), expiresMs + 2_000)
    let received = 0

    try {
      this.nc.publish(pullSubject, JSON.stringify(reqObj), { reply: inbox })
      for await (const msg of sub) {
        const status = msg.headers?.status
        if (status !== undefined) {
          const desc = msg.headers?.description ?? ''
          if (status === 100) {
            continue
          }
          if (status === 408) {
            break
          }
          if (isTerminalPullStatus(status, desc)) {
            throw new NatsJetStreamError(
              ERR_JETSTREAM_PULL_TERMINAL,
              status,
              0,
              desc.length > 0 ? desc : `Pull consumer error ${status}`,
            )
          }
          break
        }
        yield new JsMsg(msg, this.nc)
        received++
        if (received >= maxMessages) {
          break
        }
      }
    } finally {
      clearTimeout(guardTimer)
      sub.unsubscribe()
    }
  }

  async *consume(opts: ConsumeOptions = {}): AsyncGenerator<JsMsg, void, undefined> {
    const batch = opts.maxMessages ?? DEFAULT_PULL_BATCH
    const maxBytes = opts.maxBytes ?? 0
    const expiresMs = opts.expiresMs ?? DEFAULT_PULL_EXPIRES_MS
    const thresholdMsgs = opts.thresholdMessages ?? Math.max(1, Math.floor(batch / 2))
    const thresholdBytes = opts.thresholdBytes ?? Math.floor(maxBytes / 2)
    const heartbeatMs = opts.idleHeartbeatMs ?? Math.min(5_000, Math.floor(expiresMs / 2))

    const baseInbox = `_INBOX.${this.nc.nextNuid()}`
    const sub = this.nc.subscribe(`${baseInbox}.*`, { signal: opts.signal })
    const pullSubject = `${this.prefix}.CONSUMER.MSG.NEXT.${this.stream}.${this.name}`
    const pulls = new Map<string, PullBalance>()

    let totalPendingMsgs = 0
    let totalPendingBytes = 0
    let pullCounter = 0
    let heartbeatTimer: ReturnType<typeof setTimeout> | undefined

    const issuePull = (msgs: number, bytes: number): void => {
      pullCounter++
      const pullId = String(pullCounter)
      pulls.set(pullId, {
        remainingMsgs: msgs,
        remainingBytes: bytes,
        closed: false,
      })
      totalPendingMsgs += msgs
      totalPendingBytes += bytes

      const body: Record<string, number> = {
        batch: msgs,
        expires: expiresMs * 1_000_000,
      }
      if (bytes > 0) {
        body.max_bytes = bytes
      }
      if (heartbeatMs > 0) {
        body.idle_heartbeat = heartbeatMs * 1_000_000
      }
      this.nc.publish(pullSubject, JSON.stringify(body), {
        reply: `${baseInbox}.${pullId}`,
      })
    }

    const resetHeartbeat = (): void => {
      if (heartbeatTimer !== undefined) {
        clearTimeout(heartbeatTimer)
      }
      if (heartbeatMs > 0) {
        heartbeatTimer = setTimeout(() => {
          // Missed 2x heartbeat: clear stale balances and re-pull
          pulls.clear()
          totalPendingMsgs = 0
          totalPendingBytes = 0
          if (!sub.closed && !this.nc.isClosed()) {
            issuePull(batch, maxBytes)
          }
        }, heartbeatMs * 2)
      }
    }

    const maybeRefill = (): void => {
      const needMsgs = totalPendingMsgs <= thresholdMsgs
      const needBytes = maxBytes > 0 && totalPendingBytes <= thresholdBytes
      if (needMsgs || needBytes) {
        const refillMsgs = Math.max(1, batch - totalPendingMsgs)
        const refillBytes = maxBytes > 0 ? Math.max(0, maxBytes - totalPendingBytes) : 0
        issuePull(refillMsgs, refillBytes)
      }
    }

    try {
      issuePull(batch, maxBytes)
      resetHeartbeat()

      for await (const msg of sub) {
        resetHeartbeat()
        const pullId = msg.subject.slice(baseInbox.length + 1)
        const bal = pulls.get(pullId)
        if (bal === undefined || bal.closed) {
          continue
        }

        const status = msg.headers?.status
        if (status !== undefined) {
          const desc = msg.headers?.description ?? ''
          if (status === 100) {
            continue
          }
          // Terminal status for this pullId: subtract unfulfilled remainder immediately
          bal.closed = true
          totalPendingMsgs = Math.max(0, totalPendingMsgs - bal.remainingMsgs)
          totalPendingBytes = Math.max(0, totalPendingBytes - bal.remainingBytes)
          pulls.delete(pullId)

          if (isTerminalPullStatus(status, desc)) {
            throw new NatsJetStreamError(
              ERR_JETSTREAM_PULL_TERMINAL,
              status,
              0,
              desc.length > 0 ? desc : `Pull consumer error ${status}`,
            )
          }
          // Transient 408 / 409 (Leadership Change, MaxWaiting, etc.) -> refill
          maybeRefill()
          continue
        }

        bal.remainingMsgs = Math.max(0, bal.remainingMsgs - 1)
        bal.remainingBytes = Math.max(0, bal.remainingBytes - msg.data.length)
        totalPendingMsgs = Math.max(0, totalPendingMsgs - 1)
        totalPendingBytes = Math.max(0, totalPendingBytes - msg.data.length)
        if (bal.remainingMsgs === 0) {
          bal.closed = true
          pulls.delete(pullId)
        }

        yield new JsMsg(msg, this.nc)
        maybeRefill()
      }
    } finally {
      if (heartbeatTimer !== undefined) {
        clearTimeout(heartbeatTimer)
      }
      sub.unsubscribe()
    }
  }
}

export class OrderedConsumer {
  readonly stream: string
  private readonly nc: NatsConnection
  private readonly prefix: string
  private readonly timeoutMs: number
  private readonly opts: OrderedConsumerOptions
  private readonly consumersApi: ConsumersApi

  constructor(
    nc: NatsConnection,
    stream: string,
    prefix: string,
    timeoutMs: number,
    opts: OrderedConsumerOptions = {},
  ) {
    this.nc = nc
    this.stream = stream
    this.prefix = prefix
    this.timeoutMs = timeoutMs
    this.opts = opts
    this.consumersApi = new ConsumersApi(nc, prefix, timeoutMs)
  }

  private async createEphemeral(lastStreamSeq: number): Promise<ConsumerInfo> {
    const basePolicy = this.opts.deliverPolicy ?? 'all'
    const config: ConsumerConfig = {
      deliver_policy: lastStreamSeq > 0 ? 'by_start_sequence' : basePolicy,
      opt_start_seq: lastStreamSeq > 0 ? lastStreamSeq + 1 : this.opts.optStartSeq,
      opt_start_time: lastStreamSeq > 0 ? undefined : this.opts.optStartTime,
      ack_policy: 'none',
      max_deliver: 1,
      mem_storage: true,
      num_replicas: 1,
      headers_only: this.opts.headersOnly,
      filter_subjects: this.opts.filterSubjects,
    }
    return this.consumersApi.add(this.stream, config)
  }

  async *consume(opts: ConsumeOptions = {}): AsyncGenerator<JsMsg, void, undefined> {
    const maxResets = this.opts.maxResetAttempts ?? 10
    let lastStreamSeq = 0
    let resets = 0

    while (true) {
      if (opts.signal?.aborted === true) {
        throw new NatsTimeoutError(ERR_ABORTED, 'Ordered consumer aborted')
      }
      const info = await this.createEphemeral(lastStreamSeq)
      const pull = new PullConsumer(this.nc, this.stream, info.name, this.prefix, this.timeoutMs)
      let expectedConsumerSeq = 1
      let needReset = false

      try {
        for await (const jsMsg of pull.consume(opts)) {
          if (jsMsg.info.consumerSeq !== expectedConsumerSeq) {
            needReset = true
            break
          }
          if (jsMsg.info.streamSeq <= lastStreamSeq) {
            continue
          }
          expectedConsumerSeq++
          lastStreamSeq = jsMsg.info.streamSeq
          yield jsMsg
        }
      } catch (err) {
        if (err instanceof NatsTimeoutError && err.code === ERR_ABORTED) {
          throw err
        }
        needReset = true
      }

      if (!needReset) {
        return
      }
      resets++
      if (resets > maxResets) {
        throw new NatsJetStreamError(
          ERR_JETSTREAM_PULL_TERMINAL,
          409,
          0,
          `Ordered consumer exceeded ${maxResets} reset attempts`,
        )
      }
    }
  }
}

export class AtomicBatchPublisher {
  private readonly nc: NatsConnection
  private readonly batchId: string
  private readonly timeoutMs: number
  private seq: number
  private committed: boolean
  private discarded: boolean

  constructor(nc: NatsConnection, timeoutMs: number) {
    this.nc = nc
    this.batchId = nc.nextNuid()
    this.timeoutMs = timeoutMs
    this.seq = 0
    this.committed = false
    this.discarded = false
  }

  add(subject: string, payload?: string | Uint8Array, headers?: MsgHeaders): void {
    if (this.committed || this.discarded) {
      throw new NatsJetStreamError(ERR_JETSTREAM_API, 400, 0, 'Atomic batch is already closed')
    }
    this.seq++
    const hdrs = copyHeaders(headers)
    hdrs.set('Nats-Batch-Id', this.batchId)
    hdrs.set('Nats-Batch-Sequence', String(this.seq))
    // Intermediate messages MUST have no reply subject (ADR-50)
    this.nc.publish(subject, payload, { headers: hdrs })
  }

  async commit(subject: string, payload?: string | Uint8Array, headers?: MsgHeaders): Promise<BatchPubAck> {
    if (this.committed || this.discarded) {
      throw new NatsJetStreamError(ERR_JETSTREAM_API, 400, 0, 'Atomic batch is already closed')
    }
    this.committed = true
    this.seq++
    const hdrs = copyHeaders(headers)
    hdrs.set('Nats-Batch-Id', this.batchId)
    hdrs.set('Nats-Batch-Sequence', String(this.seq))
    hdrs.set('Nats-Batch-Commit', '1')
    const reply = await this.nc.request(subject, payload, {
      headers: hdrs,
      timeoutMs: this.timeoutMs,
    })
    return parseBatchPubAck(reply.string())
  }

  discard(): void {
    this.discarded = true
  }
}

export class JetStreamClient {
  private readonly nc: NatsConnection
  private readonly prefix: string
  private readonly timeoutMs: number
  private readonly maxAckPending: number
  private readonly inflightAcks: Set<Promise<void>>
  private readonly ackWaiters: Array<() => void>
  private readonly jsm: JetStreamManager

  constructor(nc: NatsConnection, opts?: JetStreamOptions) {
    this.nc = nc
    this.prefix = resolveApiPrefix(opts)
    this.timeoutMs = opts?.timeoutMs ?? DEFAULT_JS_TIMEOUT_MS
    this.maxAckPending = opts?.maxAckPending ?? DEFAULT_MAX_ACK_PENDING
    this.inflightAcks = new Set<Promise<void>>()
    this.ackWaiters = []
    this.jsm = new JetStreamManager(nc, opts)
  }

  get connection(): NatsConnection {
    return this.nc
  }

  get manager(): JetStreamManager {
    return this.jsm
  }

  get apiPrefix(): string {
    return this.prefix
  }

  private buildPublishHeaders(opts?: JsPublishOptions): MsgHeaders | undefined {
    if (opts === undefined) return undefined
    const hasCustom =
      opts.msgId !== undefined ||
      opts.expectedStream !== undefined ||
      opts.expectedLastMsgId !== undefined ||
      opts.expectedLastSeq !== undefined ||
      opts.expectedLastSubjectSeq !== undefined ||
      opts.ttl !== undefined
    if (!hasCustom) return opts.headers
    const hdrs = copyHeaders(opts.headers)
    if (opts.msgId !== undefined) hdrs.set('Nats-Msg-Id', opts.msgId)
    if (opts.expectedStream !== undefined) hdrs.set('Nats-Expected-Stream', opts.expectedStream)
    if (opts.expectedLastMsgId !== undefined) {
      hdrs.set('Nats-Expected-Last-Msg-Id', opts.expectedLastMsgId)
    }
    if (opts.expectedLastSeq !== undefined) {
      hdrs.set('Nats-Expected-Last-Sequence', String(opts.expectedLastSeq))
    }
    if (opts.expectedLastSubjectSeq !== undefined) {
      hdrs.set('Nats-Expected-Last-Subject-Sequence', String(opts.expectedLastSubjectSeq))
    }
    if (opts.ttl !== undefined) hdrs.set('Nats-TTL', opts.ttl)
    return hdrs
  }

  async publish(
    subject: string,
    payload?: string | Uint8Array,
    opts?: JsPublishOptions,
  ): Promise<PubAck> {
    const hdrs = this.buildPublishHeaders(opts)
    const timeoutMs = opts?.timeoutMs ?? this.timeoutMs
    try {
      const reply = await this.nc.request(subject, payload, { headers: hdrs, timeoutMs })
      return parsePubAck(reply.string())
    } catch (err) {
      if (err instanceof NatsRequestError && err.code === ERR_NO_RESPONDERS) {
        throw new NatsJetStreamError(
          ERR_JETSTREAM_NOT_ENABLED,
          503,
          10039,
          `No JetStream stream matches subject "${subject}"`,
          { cause: err },
        )
      }
      if (err instanceof NatsTimeoutError) {
        throw new NatsTimeoutError(ERR_JETSTREAM_TIMEOUT, err.message, { cause: err })
      }
      throw err
    }
  }

  async publishAsync(
    subject: string,
    payload?: string | Uint8Array,
    opts?: JsPublishOptions,
  ): Promise<{ readonly ack: Promise<PubAck> }> {
    while (this.inflightAcks.size >= this.maxAckPending) {
      await new Promise<void>((resolve) => {
        this.ackWaiters.push(resolve)
      })
    }
    const ackPromise = this.publish(subject, payload, opts)
    const tracked = ackPromise.then(
      () => {},
      () => {},
    )
    this.inflightAcks.add(tracked)
    void tracked.finally(() => {
      this.inflightAcks.delete(tracked)
      const waiter = this.ackWaiters.shift()
      if (waiter !== undefined) waiter()
    })
    return { ack: ackPromise }
  }

  async publishAckPending(): Promise<void> {
    if (this.inflightAcks.size === 0) return
    await Promise.all(Array.from(this.inflightAcks))
  }

  batch(): AtomicBatchPublisher {
    return new AtomicBatchPublisher(this.nc, this.timeoutMs)
  }

  consumer(stream: string, name: string): PullConsumer {
    return new PullConsumer(this.nc, stream, name, this.prefix, this.timeoutMs)
  }

  orderedConsumer(stream: string, opts?: OrderedConsumerOptions): OrderedConsumer {
    return new OrderedConsumer(this.nc, stream, this.prefix, this.timeoutMs, opts)
  }

  directGet(stream: string, req: DirectGetRequest): Promise<DirectMsg | null> {
    return this.jsm.streams.directGet(stream, req)
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.publishAckPending()
  }
}

export function jetstream(nc: NatsConnection, opts?: JetStreamOptions): JetStreamClient {
  return new JetStreamClient(nc, opts)
}

export function jetstreamManager(nc: NatsConnection, opts?: JetStreamOptions): JetStreamManager {
  return new JetStreamManager(nc, opts)
}

function decodeBase64(input: string): Uint8Array {
  const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'
  let clean = ''
  for (let i = 0; i < input.length; i++) {
    const ch = input.charAt(i)
    if (ch !== '=' && ch !== '\r' && ch !== '\n' && ch !== ' ') {
      clean += ch
    }
  }
  const outLen = Math.floor((clean.length * 3) / 4)
  const out = new Uint8Array(outLen)
  let outPos = 0
  let bits = 0
  let value = 0
  for (let i = 0; i < clean.length; i++) {
    const idx = alphabet.indexOf(clean.charAt(i))
    if (idx === -1) continue
    value = (value << 6) | idx
    bits += 6
    if (bits >= 8) {
      bits -= 8
      if (outPos < outLen) {
        out[outPos] = (value >> bits) & 0xff
        outPos++
      }
    }
  }
  return out
}
