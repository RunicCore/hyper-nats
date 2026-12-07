import type { NatsMsg } from '../connection/subscription.ts'
import { ERR_JETSTREAM_API, NatsJetStreamError } from '../errors.ts'
import type { MsgHeaders } from '../protocol/headers.ts'
import {
  parseJsonObject,
  readBoolean,
  readNumber,
  readObjectMap,
  readString,
  readStringArray,
  toJsonMap,
} from '../protocol/json.ts'

export interface JetStreamOptions {
  readonly domain?: string
  readonly apiPrefix?: string
  readonly timeoutMs?: number
  readonly maxAckPending?: number
}

export interface JsPublishOptions {
  readonly msgId?: string
  readonly expectedStream?: string
  readonly expectedLastMsgId?: string
  readonly expectedLastSeq?: number
  readonly expectedLastSubjectSeq?: number
  readonly ttl?: string
  readonly headers?: MsgHeaders
  readonly timeoutMs?: number
}

export interface PubAck {
  readonly stream: string
  readonly seq: number
  readonly duplicate: boolean
  readonly domain?: string
  readonly val?: string
}

export interface BatchPubAck {
  readonly stream: string
  readonly seq: number
  readonly batchSize: number
  readonly domain?: string
}

export interface StreamConfig {
  readonly name: string
  readonly description?: string
  readonly subjects?: readonly string[]
  readonly retention?: 'limits' | 'interest' | 'workqueue'
  readonly max_consumers?: number
  readonly max_msgs?: number
  readonly max_bytes?: number
  readonly max_age?: number
  readonly max_msgs_per_subject?: number
  readonly max_msg_size?: number
  readonly storage?: 'file' | 'memory'
  readonly num_replicas?: number
  readonly discard?: 'old' | 'new'
  readonly duplicate_window?: number
  readonly allow_direct?: boolean
  readonly allow_rollup_hdrs?: boolean
  readonly allow_msg_ttl?: boolean
  readonly allow_atomic?: boolean
  readonly deny_delete?: boolean
  readonly deny_purge?: boolean
  readonly sealed?: boolean
}

export interface StreamState {
  readonly messages: number
  readonly bytes: number
  readonly first_seq: number
  readonly last_seq: number
  readonly consumer_count: number
}

export interface StreamInfo {
  readonly config: StreamConfig
  readonly state: StreamState
  readonly created: string
}

export interface ConsumerConfig {
  readonly durable_name?: string
  readonly name?: string
  readonly description?: string
  readonly deliver_policy?: 'all' | 'last' | 'new' | 'by_start_sequence' | 'by_start_time' | 'last_per_subject'
  readonly opt_start_seq?: number
  readonly opt_start_time?: string
  readonly ack_policy?: 'none' | 'all' | 'explicit'
  readonly ack_wait?: number
  readonly max_deliver?: number
  readonly filter_subject?: string
  readonly filter_subjects?: readonly string[]
  readonly replay_policy?: 'instant' | 'original'
  readonly max_ack_pending?: number
  readonly headers_only?: boolean
  readonly max_waiting?: number
  readonly inactive_threshold?: number
  readonly mem_storage?: boolean
  readonly num_replicas?: number
}

export interface ConsumerInfo {
  readonly stream_name: string
  readonly name: string
  readonly created: string
  readonly config: ConsumerConfig
  readonly num_ack_pending: number
  readonly num_redelivered: number
  readonly num_waiting: number
  readonly num_pending: number
}

export interface DirectMsg {
  readonly stream: string
  readonly seq: number
  readonly subject: string
  readonly time: string
  readonly data: Uint8Array
  readonly headers: MsgHeaders
}

export interface FetchOptions {
  readonly maxMessages?: number
  readonly maxBytes?: number
  readonly expiresMs?: number
  readonly idleHeartbeatMs?: number
  readonly signal?: AbortSignal
}

export interface ConsumeOptions {
  readonly maxMessages?: number
  readonly maxBytes?: number
  readonly expiresMs?: number
  readonly thresholdMessages?: number
  readonly thresholdBytes?: number
  readonly idleHeartbeatMs?: number
  readonly signal?: AbortSignal
  readonly onHeartbeat?: (headers: MsgHeaders) => void
}

export interface OrderedConsumerOptions {
  readonly filterSubjects?: readonly string[]
  readonly deliverPolicy?: 'all' | 'last' | 'new' | 'by_start_sequence' | 'by_start_time' | 'last_per_subject'
  readonly optStartSeq?: number
  readonly optStartTime?: string
  readonly headersOnly?: boolean
  readonly maxResetAttempts?: number
  readonly inactiveThresholdMs?: number
  readonly onConsumerCreated?: (info: ConsumerInfo) => void
}

function parseRetention(val: string | undefined): 'limits' | 'interest' | 'workqueue' | undefined {
  if (val === 'limits' || val === 'interest' || val === 'workqueue') return val
  return undefined
}

function parseStorage(val: string | undefined): 'file' | 'memory' | undefined {
  if (val === 'file' || val === 'memory') return val
  return undefined
}

function parseDiscard(val: string | undefined): 'old' | 'new' | undefined {
  if (val === 'old' || val === 'new') return val
  return undefined
}

function parseDeliverPolicy(
  val: string | undefined,
): 'all' | 'last' | 'new' | 'by_start_sequence' | 'by_start_time' | 'last_per_subject' | undefined {
  if (
    val === 'all' ||
    val === 'last' ||
    val === 'new' ||
    val === 'by_start_sequence' ||
    val === 'by_start_time' ||
    val === 'last_per_subject'
  ) {
    return val
  }
  return undefined
}

function parseAckPolicy(val: string | undefined): 'none' | 'all' | 'explicit' | undefined {
  if (val === 'none' || val === 'all' || val === 'explicit') return val
  return undefined
}

function parseReplayPolicy(val: string | undefined): 'instant' | 'original' | undefined {
  if (val === 'instant' || val === 'original') return val
  return undefined
}

export function resolveApiPrefix(opts?: JetStreamOptions): string {
  if (opts?.apiPrefix !== undefined && opts.apiPrefix.length > 0) {
    return opts.apiPrefix.endsWith('.') ? opts.apiPrefix.slice(0, -1) : opts.apiPrefix
  }
  if (opts?.domain !== undefined && opts.domain.length > 0) {
    return `$JS.${opts.domain}.API`
  }
  return '$JS.API'
}

export function checkJsApiError(map: Map<string, unknown>): void {
  const errMap = readObjectMap(map, 'error')
  if (errMap === undefined) return
  const status = readNumber(errMap, 'code') ?? 500
  const errCode = readNumber(errMap, 'err_code') ?? 0
  const desc = readString(errMap, 'description') ?? 'JetStream API error'
  throw new NatsJetStreamError(ERR_JETSTREAM_API, status, errCode, desc)
}

export function parseJsJsonResponse(text: string): Map<string, unknown> {
  const map = parseJsonObject(text)
  if (map === null) {
    throw new NatsJetStreamError(ERR_JETSTREAM_API, 500, 0, 'Invalid JSON in JetStream API response')
  }
  checkJsApiError(map)
  return map
}

export function parsePubAck(text: string): PubAck {
  const map = parseJsJsonResponse(text)
  const stream = readString(map, 'stream')
  const seq = readNumber(map, 'seq')
  if (stream === undefined || seq === undefined) {
    throw new NatsJetStreamError(ERR_JETSTREAM_API, 500, 0, 'Malformed PubAck response')
  }
  return {
    stream,
    seq,
    duplicate: readBoolean(map, 'duplicate') ?? false,
    domain: readString(map, 'domain'),
    val: readString(map, 'val'),
  }
}

export function parseBatchPubAck(text: string): BatchPubAck {
  const map = parseJsJsonResponse(text)
  const stream = readString(map, 'stream')
  const seq = readNumber(map, 'seq')
  const batchSize = readNumber(map, 'count') ?? readNumber(map, 'batch')
  if (stream === undefined || seq === undefined || batchSize === undefined) {
    throw new NatsJetStreamError(ERR_JETSTREAM_API, 500, 0, 'Malformed BatchPubAck response')
  }
  return {
    stream,
    seq,
    batchSize,
    domain: readString(map, 'domain'),
  }
}

export function parseStreamInfo(text: string): StreamInfo {
  const map = parseJsJsonResponse(text)
  return parseStreamInfoMap(map)
}

export function parseStreamInfoMap(map: Map<string, unknown>): StreamInfo {
  const cfgMap = readObjectMap(map, 'config')
  const stateMap = readObjectMap(map, 'state')
  const name = cfgMap !== undefined ? readString(cfgMap, 'name') : undefined
  if (cfgMap === undefined || stateMap === undefined || name === undefined) {
    throw new NatsJetStreamError(ERR_JETSTREAM_API, 500, 0, 'Malformed StreamInfo response')
  }
  const config: StreamConfig = {
    name,
    description: readString(cfgMap, 'description'),
    subjects: readStringArray(cfgMap, 'subjects'),
    retention: parseRetention(readString(cfgMap, 'retention')),
    max_consumers: readNumber(cfgMap, 'max_consumers'),
    max_msgs: readNumber(cfgMap, 'max_msgs'),
    max_bytes: readNumber(cfgMap, 'max_bytes'),
    max_age: readNumber(cfgMap, 'max_age'),
    max_msgs_per_subject: readNumber(cfgMap, 'max_msgs_per_subject'),
    max_msg_size: readNumber(cfgMap, 'max_msg_size'),
    storage: parseStorage(readString(cfgMap, 'storage')),
    num_replicas: readNumber(cfgMap, 'num_replicas'),
    discard: parseDiscard(readString(cfgMap, 'discard')),
    duplicate_window: readNumber(cfgMap, 'duplicate_window'),
    allow_direct: readBoolean(cfgMap, 'allow_direct'),
    allow_rollup_hdrs: readBoolean(cfgMap, 'allow_rollup_hdrs'),
    allow_msg_ttl: readBoolean(cfgMap, 'allow_msg_ttl'),
    allow_atomic: readBoolean(cfgMap, 'allow_atomic'),
    deny_delete: readBoolean(cfgMap, 'deny_delete'),
    deny_purge: readBoolean(cfgMap, 'deny_purge'),
    sealed: readBoolean(cfgMap, 'sealed'),
  }
  const state: StreamState = {
    messages: readNumber(stateMap, 'messages') ?? 0,
    bytes: readNumber(stateMap, 'bytes') ?? 0,
    first_seq: readNumber(stateMap, 'first_seq') ?? 0,
    last_seq: readNumber(stateMap, 'last_seq') ?? 0,
    consumer_count: readNumber(stateMap, 'consumer_count') ?? 0,
  }
  return {
    config,
    state,
    created: readString(map, 'created') ?? '',
  }
}

export function parseConsumerInfo(text: string): ConsumerInfo {
  const map = parseJsJsonResponse(text)
  return parseConsumerInfoMap(map)
}

export function parseConsumerInfoMap(map: Map<string, unknown>): ConsumerInfo {
  const streamName = readString(map, 'stream_name')
  const name = readString(map, 'name')
  const cfgMap = readObjectMap(map, 'config')
  if (streamName === undefined || name === undefined || cfgMap === undefined) {
    throw new NatsJetStreamError(ERR_JETSTREAM_API, 500, 0, 'Malformed ConsumerInfo response')
  }
  const config: ConsumerConfig = {
    durable_name: readString(cfgMap, 'durable_name'),
    name: readString(cfgMap, 'name'),
    description: readString(cfgMap, 'description'),
    deliver_policy: parseDeliverPolicy(readString(cfgMap, 'deliver_policy')),
    opt_start_seq: readNumber(cfgMap, 'opt_start_seq'),
    opt_start_time: readString(cfgMap, 'opt_start_time'),
    ack_policy: parseAckPolicy(readString(cfgMap, 'ack_policy')),
    ack_wait: readNumber(cfgMap, 'ack_wait'),
    max_deliver: readNumber(cfgMap, 'max_deliver'),
    filter_subject: readString(cfgMap, 'filter_subject'),
    filter_subjects: readStringArray(cfgMap, 'filter_subjects'),
    replay_policy: parseReplayPolicy(readString(cfgMap, 'replay_policy')),
    max_ack_pending: readNumber(cfgMap, 'max_ack_pending'),
    headers_only: readBoolean(cfgMap, 'headers_only'),
    max_waiting: readNumber(cfgMap, 'max_waiting'),
    inactive_threshold: readNumber(cfgMap, 'inactive_threshold'),
    mem_storage: readBoolean(cfgMap, 'mem_storage'),
    num_replicas: readNumber(cfgMap, 'num_replicas'),
  }
  return {
    stream_name: streamName,
    name,
    created: readString(map, 'created') ?? '',
    config,
    num_ack_pending: readNumber(map, 'num_ack_pending') ?? 0,
    num_redelivered: readNumber(map, 'num_redelivered') ?? 0,
    num_waiting: readNumber(map, 'num_waiting') ?? 0,
    num_pending: readNumber(map, 'num_pending') ?? 0,
  }
}

export function parseDirectMsg(msg: NatsMsg): DirectMsg | null {
  const hdrs = msg.headers
  if (hdrs === undefined) {
    throw new NatsJetStreamError(ERR_JETSTREAM_API, 500, 0, 'Direct Get response missing headers')
  }
  if (hdrs.status === 404) {
    return null
  }
  if (hdrs.status !== undefined && hdrs.status >= 400) {
    throw new NatsJetStreamError(
      ERR_JETSTREAM_API,
      hdrs.status,
      0,
      hdrs.description ?? `Direct Get error ${hdrs.status}`,
    )
  }
  const stream = hdrs.get('Nats-Stream') ?? ''
  const seqStr = hdrs.get('Nats-Sequence') ?? '0'
  const subject = hdrs.get('Nats-Subject') ?? ''
  const time = hdrs.get('Nats-Time-Stamp') ?? ''
  const seq = Number.parseInt(seqStr, 10)
  return {
    stream,
    seq: Number.isFinite(seq) ? seq : 0,
    subject,
    time,
    data: msg.data,
    headers: hdrs,
  }
}

export function parseObjectArray(items: unknown[] | undefined): Map<string, unknown>[] {
  if (items === undefined) return []
  const out: Map<string, unknown>[] = []
  for (let i = 0; i < items.length; i++) {
    const m = toJsonMap(items[i])
    if (m !== null) out.push(m)
  }
  return out
}
