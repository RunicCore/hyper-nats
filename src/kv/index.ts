import {
  ERR_KV_CAS_MISMATCH,
  ERR_KV_NOT_FOUND,
  NatsJetStreamError,
  NatsKvError,
} from '../errors.ts'
import type {
  DirectMsg,
  JetStreamClient,
  JsMsg,
  StreamConfig,
  StreamInfo,
} from '../jetstream/index.ts'
import { MsgHeaders } from '../protocol/headers.ts'
import {
  validateKvBucket,
  validateKvFilter,
  validateKvKey,
} from '../protocol/scanner.ts'

export type KvOperation = 'PUT' | 'DEL' | 'PURGE'

export interface KvEntry {
  readonly bucket: string
  readonly key: string
  readonly value: Uint8Array
  readonly revision: number
  readonly created: string
  readonly operation: KvOperation
  string(): string
  json(): unknown
}

export interface KvBucketOptions {
  readonly description?: string
  readonly history?: number
  readonly ttlMs?: number
  readonly maxBytes?: number
  readonly maxValueSize?: number
  readonly replicas?: number
  readonly storage?: 'file' | 'memory'
  readonly allowMsgTtl?: boolean
}

export interface KvPutOptions {
  readonly ttl?: string
}

export interface KvDeleteOptions {
  readonly previousSeq?: number
}

export interface KvWatchOptions {
  readonly includeHistory?: boolean
  readonly ignoreDeletes?: boolean
  readonly metaOnly?: boolean
  readonly signal?: AbortSignal
  readonly onInitialized?: () => void
}

class KvEntryImpl implements KvEntry {
  readonly bucket: string
  readonly key: string
  readonly value: Uint8Array
  readonly revision: number
  readonly created: string
  readonly operation: KvOperation

  constructor(
    bucket: string,
    key: string,
    value: Uint8Array,
    revision: number,
    created: string,
    operation: KvOperation,
  ) {
    this.bucket = bucket
    this.key = key
    this.value = value
    this.revision = revision
    this.created = created
    this.operation = operation
  }

  string(): string {
    if (this.value.length === 0) return ''
    return new TextDecoder('utf-8', { fatal: false, ignoreBOM: false }).decode(this.value)
  }

  json(): unknown {
    return JSON.parse(this.string())
  }
}

function parseKvOperation(hdrs: MsgHeaders | undefined): KvOperation {
  const op = hdrs?.get('KV-Operation')
  if (op === 'DEL') return 'DEL'
  if (op === 'PURGE') return 'PURGE'
  return 'PUT'
}

function directMsgToEntry(bucket: string, prefix: string, dm: DirectMsg): KvEntry {
  const key = dm.subject.startsWith(prefix) ? dm.subject.slice(prefix.length) : dm.subject
  return new KvEntryImpl(
    bucket,
    key,
    dm.data,
    dm.seq,
    dm.time,
    parseKvOperation(dm.headers),
  )
}

function jsMsgToEntry(bucket: string, prefix: string, jm: JsMsg): KvEntry {
  const key = jm.subject.startsWith(prefix) ? jm.subject.slice(prefix.length) : jm.subject
  return new KvEntryImpl(
    bucket,
    key,
    jm.data,
    jm.seq,
    new Date(jm.info.timestampMs).toISOString(),
    parseKvOperation(jm.headers),
  )
}

export class KvWatcher {
  private readonly js: JetStreamClient
  private readonly bucket: string
  private readonly streamName: string
  private readonly subjectPrefix: string
  private readonly filter: string
  private readonly opts: KvWatchOptions
  private readonly controller: AbortController
  private abortListener: (() => void) | undefined
  private stopped: boolean

  constructor(
    js: JetStreamClient,
    bucket: string,
    streamName: string,
    subjectPrefix: string,
    filter: string,
    opts: KvWatchOptions,
  ) {
    this.js = js
    this.bucket = bucket
    this.streamName = streamName
    this.subjectPrefix = subjectPrefix
    this.filter = filter
    this.opts = opts
    this.controller = new AbortController()
    this.abortListener = undefined
    this.stopped = false

    if (opts.signal !== undefined) {
      if (opts.signal.aborted) {
        this.stop()
      } else {
        const onAbort = (): void => {
          this.stop()
        }
        this.abortListener = onAbort
        opts.signal.addEventListener('abort', onAbort, { once: true })
      }
    }
  }

  private cleanupSignal(): void {
    if (this.opts.signal !== undefined && this.abortListener !== undefined) {
      this.opts.signal.removeEventListener('abort', this.abortListener)
      this.abortListener = undefined
    }
  }

  stop(): void {
    this.cleanupSignal()
    if (!this.stopped) {
      this.stopped = true
      this.controller.abort()
    }
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<KvEntry, void, undefined> {
    let initialized = false
    const fireInitialized = (): void => {
      if (!initialized) {
        initialized = true
        if (this.opts.onInitialized !== undefined) {
          this.opts.onInitialized()
        }
      }
    }

    const ordered = this.js.orderedConsumer(this.streamName, {
      filterSubjects: [`${this.subjectPrefix}${this.filter}`],
      deliverPolicy: this.opts.includeHistory === true ? 'all' : 'last_per_subject',
      headersOnly: this.opts.metaOnly,
      onConsumerCreated: (info) => {
        if (info.num_pending === 0) {
          fireInitialized()
        }
      },
    })

    try {
      for await (const msg of ordered.consume({ signal: this.controller.signal })) {
        const entry = jsMsgToEntry(this.bucket, this.subjectPrefix, msg)
        if (!initialized && msg.info.pending === 0) {
          fireInitialized()
        }
        if (this.opts.ignoreDeletes === true && (entry.operation === 'DEL' || entry.operation === 'PURGE')) {
          continue
        }
        yield entry
      }
    } catch (err) {
      if (this.stopped) return
      throw err
    } finally {
      this.cleanupSignal()
    }
  }

  [Symbol.dispose](): void {
    this.stop()
  }

  [Symbol.asyncDispose](): Promise<void> {
    this.stop()
    return Promise.resolve()
  }
}

export class KeyValue {
  readonly bucket: string
  readonly streamName: string
  private readonly js: JetStreamClient
  private readonly subjectPrefix: string

  constructor(js: JetStreamClient, bucket: string) {
    validateKvBucket(bucket)
    this.js = js
    this.bucket = bucket
    this.streamName = `KV_${bucket}`
    this.subjectPrefix = `$KV.${bucket}.`
  }

  async getRaw(key: string): Promise<KvEntry | null> {
    validateKvKey(key)
    const dm = await this.js.directGet(this.streamName, {
      last_by_subj: `${this.subjectPrefix}${key}`,
    })
    if (dm === null) return null
    return directMsgToEntry(this.bucket, this.subjectPrefix, dm)
  }

  async get(key: string): Promise<KvEntry | null> {
    const entry = await this.getRaw(key)
    if (entry === null) return null
    if (entry.operation === 'DEL' || entry.operation === 'PURGE') {
      return null
    }
    return entry
  }

  async getRevision(key: string, revision: number): Promise<KvEntry | null> {
    validateKvKey(key)
    const dm = await this.js.directGet(this.streamName, { seq: revision })
    if (dm === null) return null
    const entry = directMsgToEntry(this.bucket, this.subjectPrefix, dm)
    if (entry.key !== key) return null
    if (entry.operation === 'DEL' || entry.operation === 'PURGE') return null
    return entry
  }

  async put(
    key: string,
    value: string | Uint8Array,
    opts?: KvPutOptions,
  ): Promise<number> {
    validateKvKey(key)
    const ack = await this.js.publish(`${this.subjectPrefix}${key}`, value, {
      ttl: opts?.ttl,
    })
    return ack.seq
  }

  async create(
    key: string,
    value: string | Uint8Array,
    opts?: KvPutOptions,
  ): Promise<number> {
    validateKvKey(key)
    try {
      const ack = await this.js.publish(`${this.subjectPrefix}${key}`, value, {
        expectedLastSubjectSeq: 0,
        ttl: opts?.ttl,
      })
      return ack.seq
    } catch (err) {
      if (err instanceof NatsJetStreamError && err.errCode === 10071) {
        // ADR-8: if latest entry is DEL or PURGE, retry CAS update at its revision
        const latest = await this.getRaw(key)
        if (latest !== null && (latest.operation === 'DEL' || latest.operation === 'PURGE')) {
          return this.update(key, value, latest.revision, opts)
        }
        throw new NatsKvError(
          ERR_KV_CAS_MISMATCH,
          `KV key "${key}" already exists in bucket "${this.bucket}"`,
          { cause: err },
        )
      }
      throw err
    }
  }

  async update(
    key: string,
    value: string | Uint8Array,
    lastRevision: number,
    opts?: KvPutOptions,
  ): Promise<number> {
    validateKvKey(key)
    try {
      const ack = await this.js.publish(`${this.subjectPrefix}${key}`, value, {
        expectedLastSubjectSeq: lastRevision,
        ttl: opts?.ttl,
      })
      return ack.seq
    } catch (err) {
      if (err instanceof NatsJetStreamError && err.errCode === 10071) {
        throw new NatsKvError(
          ERR_KV_CAS_MISMATCH,
          `KV revision mismatch on key "${key}" (expected ${lastRevision})`,
          { cause: err },
        )
      }
      throw err
    }
  }

  async delete(key: string, opts?: KvDeleteOptions): Promise<number> {
    validateKvKey(key)
    const hdrs = new MsgHeaders()
    hdrs.set('KV-Operation', 'DEL')
    try {
      const ack = await this.js.publish(`${this.subjectPrefix}${key}`, new Uint8Array(0), {
        headers: hdrs,
        expectedLastSubjectSeq: opts?.previousSeq,
      })
      return ack.seq
    } catch (err) {
      if (err instanceof NatsJetStreamError && err.errCode === 10071) {
        throw new NatsKvError(
          ERR_KV_CAS_MISMATCH,
          `KV delete revision mismatch on key "${key}"`,
          { cause: err },
        )
      }
      throw err
    }
  }

  async purge(key: string, opts?: KvDeleteOptions): Promise<number> {
    validateKvKey(key)
    const hdrs = new MsgHeaders()
    hdrs.set('KV-Operation', 'PURGE')
    hdrs.set('Nats-Rollup', 'sub')
    try {
      const ack = await this.js.publish(`${this.subjectPrefix}${key}`, new Uint8Array(0), {
        headers: hdrs,
        expectedLastSubjectSeq: opts?.previousSeq,
      })
      return ack.seq
    } catch (err) {
      if (err instanceof NatsJetStreamError && err.errCode === 10071) {
        throw new NatsKvError(
          ERR_KV_CAS_MISMATCH,
          `KV purge revision mismatch on key "${key}"`,
          { cause: err },
        )
      }
      throw err
    }
  }

  async keys(filter = '>'): Promise<string[]> {
    validateKvFilter(filter)
    const out: string[] = []
    for await (const dm of this.js.manager.streams.directGetBatch(this.streamName, {
      multi_last: [`${this.subjectPrefix}${filter}`],
    })) {
      const entry = directMsgToEntry(this.bucket, this.subjectPrefix, dm)
      if (entry.operation !== 'DEL' && entry.operation !== 'PURGE') {
        out.push(entry.key)
      }
    }
    return out
  }

  async history(key: string): Promise<KvEntry[]> {
    validateKvKey(key)
    const latest = await this.getRaw(key)
    if (latest === null) {
      throw new NatsKvError(
        ERR_KV_NOT_FOUND,
        `KV key "${key}" not found in bucket "${this.bucket}"`,
      )
    }
    const targetSeq = latest.revision
    const subject = `${this.subjectPrefix}${key}`
    const ordered = this.js.orderedConsumer(this.streamName, {
      filterSubjects: [subject],
      deliverPolicy: 'all',
    })
    const out: KvEntry[] = []
    const ac = new AbortController()
    try {
      for await (const msg of ordered.consume({ expiresMs: 2_000, signal: ac.signal })) {
        out.push(jsMsgToEntry(this.bucket, this.subjectPrefix, msg))
        if (msg.seq >= targetSeq) {
          ac.abort()
          break
        }
      }
    } catch (err) {
      if (!ac.signal.aborted) {
        throw err
      }
    }
    if (out.length === 0) {
      throw new NatsKvError(
        ERR_KV_NOT_FOUND,
        `KV key "${key}" not found in bucket "${this.bucket}"`,
      )
    }
    return out
  }

  watch(filter = '>', opts: KvWatchOptions = {}): KvWatcher {
    validateKvFilter(filter)
    return new KvWatcher(
      this.js,
      this.bucket,
      this.streamName,
      this.subjectPrefix,
      filter,
      opts,
    )
  }

  status(): Promise<StreamInfo> {
    return this.js.manager.streams.info(this.streamName)
  }

  [Symbol.asyncDispose](): Promise<void> {
    return Promise.resolve()
  }
}

export function kv(js: JetStreamClient, bucket: string): KeyValue {
  return new KeyValue(js, bucket)
}

export async function createBucket(
  js: JetStreamClient,
  bucket: string,
  opts: KvBucketOptions = {},
): Promise<KeyValue> {
  validateKvBucket(bucket)
  const config: StreamConfig = {
    name: `KV_${bucket}`,
    description: opts.description,
    subjects: [`$KV.${bucket}.>`],
    max_msgs_per_subject: opts.history ?? 1,
    max_age: opts.ttlMs !== undefined ? opts.ttlMs * 1_000_000 : undefined,
    max_bytes: opts.maxBytes,
    max_msg_size: opts.maxValueSize,
    num_replicas: opts.replicas ?? 1,
    storage: opts.storage ?? 'file',
    allow_direct: true,
    allow_rollup_hdrs: true,
    allow_msg_ttl: opts.allowMsgTtl === true,
    deny_delete: true,
    discard: 'new',
  }
  await js.manager.streams.add(config)
  return new KeyValue(js, bucket)
}

export function openBucket(js: JetStreamClient, bucket: string): KeyValue {
  return new KeyValue(js, bucket)
}

export function deleteBucket(js: JetStreamClient, bucket: string): Promise<boolean> {
  validateKvBucket(bucket)
  return js.manager.streams.delete(`KV_${bucket}`)
}
