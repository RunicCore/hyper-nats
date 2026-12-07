import {
  ERR_ABORTED,
  NatsSlowConsumerError,
  NatsTimeoutError,
} from '../errors.ts'
import type { MsgHeaders, Utf8Decoder } from '../protocol/headers.ts'

const DEFAULT_MAX_PENDING_MSGS = 65_536
const DEFAULT_MAX_PENDING_BYTES = 67_108_864 // 64 MiB

export interface PublishOptions {
  readonly reply?: string
  readonly headers?: MsgHeaders
}

export interface SubscribeOptions {
  readonly queue?: string
  readonly max?: number
  readonly maxPendingMsgs?: number
  readonly maxPendingBytes?: number
  readonly onSlowConsumer?: 'drop-newest' | 'error'
  readonly signal?: AbortSignal
}

export type MsgResponder = (
  subject: string,
  payload?: string | Uint8Array,
  opts?: PublishOptions,
) => void

export class NatsMsg {
  readonly subject: string
  readonly sid: number
  readonly reply: string | undefined
  readonly data: Uint8Array
  readonly headers: MsgHeaders | undefined
  private readonly decoder: Utf8Decoder
  private readonly responder: MsgResponder

  constructor(
    subject: string,
    sid: number,
    reply: string | undefined,
    data: Uint8Array,
    headers: MsgHeaders | undefined,
    decoder: Utf8Decoder,
    responder: MsgResponder,
  ) {
    this.subject = subject
    this.sid = sid
    this.reply = reply
    this.data = data
    this.headers = headers
    this.decoder = decoder
    this.responder = responder
  }

  string(): string {
    if (this.data.length === 0) return ''
    return this.decoder.decode(this.data)
  }

  json(): unknown {
    return JSON.parse(this.string())
  }

  respond(payload?: string | Uint8Array, opts?: { readonly headers?: MsgHeaders }): boolean {
    if (this.reply === undefined || this.reply.length === 0) {
      return false
    }
    this.responder(this.reply, payload, opts)
    return true
  }
}

export interface InternalSubHooks {
  onUnsubscribe(sid: number, maxMsgs?: number): void
  onFlush(): Promise<void>
}

export interface ManagedSub {
  readonly sid: number
  readonly subject: string
  readonly queue: string | undefined
  readonly remainingMax: number | undefined
  readonly closed: boolean
  deliver(msg: NatsMsg): void
  fail(err: Error): void
  closeInternal(): void
  waitDrained(): Promise<void>
}

export class AsyncSubscription implements ManagedSub {
  readonly sid: number
  readonly subject: string
  readonly queue: string | undefined
  private readonly hooks: InternalSubHooks
  private readonly maxPendingMsgs: number
  private readonly maxPendingBytes: number
  private readonly onSlowConsumer: 'drop-newest' | 'error'
  private readonly signal: AbortSignal | undefined
  private readonly queueBuf: NatsMsg[]
  private head: number
  private pendingBytes: number
  private receivedCount: number
  private maxMsgs: number | undefined
  private droppedCount: number
  private isClosed: boolean
  private isDraining: boolean
  private drainPromise: Promise<void> | undefined
  private terminalErr: Error | undefined
  private waiterResolve: (() => void) | undefined
  private drainWaiters: Array<() => void>
  private abortListener: (() => void) | undefined

  constructor(
    sid: number,
    subject: string,
    opts: SubscribeOptions,
    hooks: InternalSubHooks,
  ) {
    this.sid = sid
    this.subject = subject
    this.queue = opts.queue
    this.hooks = hooks
    this.maxPendingMsgs = opts.maxPendingMsgs ?? DEFAULT_MAX_PENDING_MSGS
    this.maxPendingBytes = opts.maxPendingBytes ?? DEFAULT_MAX_PENDING_BYTES
    this.onSlowConsumer = opts.onSlowConsumer ?? 'drop-newest'
    this.signal = opts.signal
    this.queueBuf = []
    this.head = 0
    this.pendingBytes = 0
    this.receivedCount = 0
    this.maxMsgs = opts.max
    this.droppedCount = 0
    this.isClosed = false
    this.isDraining = false
    this.drainPromise = undefined
    this.terminalErr = undefined
    this.waiterResolve = undefined
    this.drainWaiters = []
    this.abortListener = undefined

    if (this.signal !== undefined) {
      if (this.signal.aborted) {
        this.fail(new NatsTimeoutError(ERR_ABORTED, 'Subscription aborted'))
      } else {
        const onAbort = (): void => {
          this.hooks.onUnsubscribe(this.sid)
          this.fail(new NatsTimeoutError(ERR_ABORTED, 'Subscription aborted'))
        }
        this.abortListener = onAbort
        this.signal.addEventListener('abort', onAbort, { once: true })
      }
    }
  }

  get closed(): boolean {
    return this.isClosed
  }

  get received(): number {
    return this.receivedCount
  }

  get dropped(): number {
    return this.droppedCount
  }

  get pending(): number {
    return this.queueBuf.length - this.head
  }

  get remainingMax(): number | undefined {
    if (this.maxMsgs === undefined) return undefined
    const rem = this.maxMsgs - this.receivedCount
    return rem > 0 ? rem : 0
  }

  deliver(msg: NatsMsg): void {
    if (this.isClosed) return
    const pendingCount = this.queueBuf.length - this.head
    if (
      pendingCount >= this.maxPendingMsgs ||
      this.pendingBytes + msg.data.length > this.maxPendingBytes
    ) {
      this.droppedCount++
      if (this.onSlowConsumer === 'error') {
        this.hooks.onUnsubscribe(this.sid)
        this.fail(
          new NatsSlowConsumerError(
            this.droppedCount,
            `Slow consumer on subject "${this.subject}" (dropped ${this.droppedCount} messages)`,
          ),
        )
      }
      return
    }
    this.receivedCount++
    this.queueBuf.push(msg)
    this.pendingBytes += msg.data.length
    if (this.maxMsgs !== undefined && this.receivedCount >= this.maxMsgs) {
      this.isClosed = true
      this.cleanupAbort()
    }
    this.wakeWaiter()
  }

  fail(err: Error): void {
    if (this.terminalErr === undefined) {
      this.terminalErr = err
    }
    this.isClosed = true
    this.cleanupAbort()
    this.wakeWaiter()
    this.resolveDrainWaiters()
  }

  closeInternal(): void {
    this.isClosed = true
    this.cleanupAbort()
    this.wakeWaiter()
    if (this.pending === 0) {
      this.resolveDrainWaiters()
    }
  }

  unsubscribe(after?: number): void {
    if (this.isClosed) return
    if (after !== undefined && after > 0) {
      this.maxMsgs = this.receivedCount + after
      this.hooks.onUnsubscribe(this.sid, after)
      return
    }
    this.isClosed = true
    this.cleanupAbort()
    this.hooks.onUnsubscribe(this.sid)
    this.wakeWaiter()
    this.resolveDrainWaiters()
  }

  drain(): Promise<void> {
    if (this.drainPromise !== undefined) {
      return this.drainPromise
    }
    this.isDraining = true
    this.drainPromise = this.runDrain()
    return this.drainPromise
  }

  private async runDrain(): Promise<void> {
    if (!this.isClosed) {
      this.hooks.onUnsubscribe(this.sid)
      try {
        await this.hooks.onFlush()
      } catch {
        // Connection may already be closing
      }
      this.isClosed = true
      this.cleanupAbort()
      this.wakeWaiter()
    }
    await this.waitDrained()
  }

  waitDrained(): Promise<void> {
    if (this.pending === 0 && (this.isClosed || this.isDraining)) {
      return Promise.resolve()
    }
    if (this.pending === 0) {
      return Promise.resolve()
    }
    return new Promise<void>((resolve) => {
      this.drainWaiters.push(resolve)
    })
  }

  private wakeWaiter(): void {
    const fn = this.waiterResolve
    if (fn !== undefined) {
      this.waiterResolve = undefined
      fn()
    }
  }

  private resolveDrainWaiters(): void {
    const waiters = this.drainWaiters
    if (waiters.length === 0) return
    this.drainWaiters = []
    for (let i = 0; i < waiters.length; i++) {
      const fn = waiters[i]
      if (fn !== undefined) fn()
    }
  }

  private cleanupAbort(): void {
    if (this.signal !== undefined && this.abortListener !== undefined) {
      this.signal.removeEventListener('abort', this.abortListener)
      this.abortListener = undefined
    }
  }

  private shiftMsg(): NatsMsg | undefined {
    if (this.head >= this.queueBuf.length) return undefined
    const msg = this.queueBuf[this.head]
    this.head++
    if (msg !== undefined) {
      this.pendingBytes -= msg.data.length
    }
    if (this.head > 64 && this.head * 2 >= this.queueBuf.length) {
      this.queueBuf.splice(0, this.head)
      this.head = 0
    } else if (this.head === this.queueBuf.length) {
      this.queueBuf.length = 0
      this.head = 0
    }
    if (this.pending === 0) {
      this.resolveDrainWaiters()
    }
    return msg
  }

  async *[Symbol.asyncIterator](): AsyncGenerator<NatsMsg, void, undefined> {
    try {
      while (true) {
        const next = this.shiftMsg()
        if (next !== undefined) {
          yield next
          continue
        }
        if (this.terminalErr !== undefined) {
          throw this.terminalErr
        }
        if (this.isClosed) {
          return
        }
        await new Promise<void>((resolve) => {
          this.waiterResolve = resolve
        })
      }
    } finally {
      this.cleanupAbort()
      if (!this.isClosed) {
        this.unsubscribe()
      }
      this.resolveDrainWaiters()
    }
  }

  [Symbol.dispose](): void {
    this.unsubscribe()
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.drain()
  }
}

export type MsgCallback = (msg: NatsMsg) => void | Promise<void>

export class CallbackSubscription implements ManagedSub {
  readonly sid: number
  readonly subject: string
  readonly queue: string | undefined
  private readonly handler: MsgCallback
  private readonly hooks: InternalSubHooks
  private readonly maxPendingMsgs: number
  private readonly maxPendingBytes: number
  private readonly onSlowConsumer: 'drop-newest' | 'error'
  private readonly onHandlerError: ((err: Error) => void) | undefined
  private readonly signal: AbortSignal | undefined
  private readonly queueBuf: NatsMsg[]
  private head: number
  private pendingBytes: number
  private receivedCount: number
  private maxMsgs: number | undefined
  private droppedCount: number
  private isClosed: boolean
  private pumping: boolean
  private drainPromise: Promise<void> | undefined
  private drainWaiters: Array<() => void>
  private abortListener: (() => void) | undefined

  constructor(
    sid: number,
    subject: string,
    handler: MsgCallback,
    opts: SubscribeOptions,
    hooks: InternalSubHooks,
    onHandlerError?: (err: Error) => void,
  ) {
    this.sid = sid
    this.subject = subject
    this.queue = opts.queue
    this.handler = handler
    this.hooks = hooks
    this.maxPendingMsgs = opts.maxPendingMsgs ?? DEFAULT_MAX_PENDING_MSGS
    this.maxPendingBytes = opts.maxPendingBytes ?? DEFAULT_MAX_PENDING_BYTES
    this.onSlowConsumer = opts.onSlowConsumer ?? 'drop-newest'
    this.onHandlerError = onHandlerError
    this.signal = opts.signal
    this.queueBuf = []
    this.head = 0
    this.pendingBytes = 0
    this.receivedCount = 0
    this.maxMsgs = opts.max
    this.droppedCount = 0
    this.isClosed = false
    this.pumping = false
    this.drainPromise = undefined
    this.drainWaiters = []
    this.abortListener = undefined

    if (this.signal !== undefined) {
      if (this.signal.aborted) {
        this.fail(new NatsTimeoutError(ERR_ABORTED, 'Subscription aborted'))
      } else {
        const onAbort = (): void => {
          this.hooks.onUnsubscribe(this.sid)
          this.fail(new NatsTimeoutError(ERR_ABORTED, 'Subscription aborted'))
        }
        this.abortListener = onAbort
        this.signal.addEventListener('abort', onAbort, { once: true })
      }
    }
  }

  private cleanupAbort(): void {
    if (this.signal !== undefined && this.abortListener !== undefined) {
      this.signal.removeEventListener('abort', this.abortListener)
      this.abortListener = undefined
    }
  }

  get closed(): boolean {
    return this.isClosed
  }

  get received(): number {
    return this.receivedCount
  }

  get dropped(): number {
    return this.droppedCount
  }

  get pending(): number {
    return this.queueBuf.length - this.head
  }

  get remainingMax(): number | undefined {
    if (this.maxMsgs === undefined) return undefined
    const rem = this.maxMsgs - this.receivedCount
    return rem > 0 ? rem : 0
  }

  deliver(msg: NatsMsg): void {
    if (this.isClosed) return
    const pendingCount = this.queueBuf.length - this.head
    if (
      pendingCount >= this.maxPendingMsgs ||
      this.pendingBytes + msg.data.length > this.maxPendingBytes
    ) {
      this.droppedCount++
      if (this.onSlowConsumer === 'error' && this.onHandlerError !== undefined) {
        this.hooks.onUnsubscribe(this.sid)
        this.isClosed = true
        this.cleanupAbort()
        this.onHandlerError(
          new NatsSlowConsumerError(
            this.droppedCount,
            `Slow consumer on subject "${this.subject}"`,
          ),
        )
      }
      return
    }
    this.receivedCount++
    this.queueBuf.push(msg)
    this.pendingBytes += msg.data.length
    if (this.maxMsgs !== undefined && this.receivedCount >= this.maxMsgs) {
      this.isClosed = true
      this.cleanupAbort()
    }
    if (!this.pumping) {
      void this.pump()
    }
  }

  private async pump(): Promise<void> {
    this.pumping = true
    try {
      while (this.head < this.queueBuf.length) {
        const msg = this.queueBuf[this.head]
        this.head++
        if (msg !== undefined) {
          this.pendingBytes -= msg.data.length
          try {
            await this.handler(msg)
          } catch (err) {
            if (this.onHandlerError !== undefined) {
              this.onHandlerError(err instanceof Error ? err : new Error(String(err)))
            }
          }
        }
        if (this.head > 64 && this.head * 2 >= this.queueBuf.length) {
          this.queueBuf.splice(0, this.head)
          this.head = 0
        }
      }
      this.queueBuf.length = 0
      this.head = 0
    } finally {
      this.pumping = false
      if (this.pending === 0) {
        this.resolveDrainWaiters()
      }
    }
  }

  fail(err: Error): void {
    this.isClosed = true
    this.cleanupAbort()
    if (this.onHandlerError !== undefined) {
      this.onHandlerError(err)
    }
    if (!this.pumping) {
      this.resolveDrainWaiters()
    }
  }

  closeInternal(): void {
    this.isClosed = true
    this.cleanupAbort()
    if (!this.pumping && this.pending === 0) {
      this.resolveDrainWaiters()
    }
  }

  unsubscribe(after?: number): void {
    if (this.isClosed) return
    if (after !== undefined && after > 0) {
      this.maxMsgs = this.receivedCount + after
      this.hooks.onUnsubscribe(this.sid, after)
      return
    }
    this.isClosed = true
    this.cleanupAbort()
    this.hooks.onUnsubscribe(this.sid)
    if (!this.pumping && this.pending === 0) {
      this.resolveDrainWaiters()
    }
  }

  drain(): Promise<void> {
    if (this.drainPromise !== undefined) {
      return this.drainPromise
    }
    this.drainPromise = this.runDrain()
    return this.drainPromise
  }

  private async runDrain(): Promise<void> {
    if (!this.isClosed) {
      this.hooks.onUnsubscribe(this.sid)
      try {
        await this.hooks.onFlush()
      } catch {
        // Ignore flush error during teardown
      }
      this.isClosed = true
      this.cleanupAbort()
    }
    await this.waitDrained()
  }

  waitDrained(): Promise<void> {
    if (!this.pumping && this.pending === 0) {
      return Promise.resolve()
    }
    return new Promise<void>((resolve) => {
      this.drainWaiters.push(resolve)
    })
  }

  private resolveDrainWaiters(): void {
    const waiters = this.drainWaiters
    if (waiters.length === 0) return
    this.drainWaiters = []
    for (let i = 0; i < waiters.length; i++) {
      const fn = waiters[i]
      if (fn !== undefined) fn()
    }
  }

  [Symbol.dispose](): void {
    this.unsubscribe()
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.drain()
  }
}
