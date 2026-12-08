import { parseCreds } from '../auth/creds.ts'
import { NKeyPair } from '../auth/nkeys.ts'
import {
  type NatsAuthConfig,
  type NatsConnectionOptions,
  type NatsTlsConfig,
  type NatsTransport,
  type NatsTransportFactory,
  type ParsedServerUrl,
  parseServerInfo,
  parseServerUrl,
  type ServerInfo,
  validateTlsConfig,
} from '../config.ts'
import {
  ERR_ABORTED,
  ERR_AUTH_FAILED,
  ERR_CONNECT_FAILED,
  ERR_CONNECT_TIMEOUT,
  ERR_DISCONNECTED,
  ERR_DRAINING_OR_CLOSED,
  ERR_MAX_PAYLOAD,
  ERR_MAX_RECONNECTS,
  ERR_NO_RESPONDERS,
  ERR_RECONNECT_BUF_FULL,
  ERR_REQUEST_TIMEOUT,
  ERR_SERVER_ERR,
  ERR_TLS,
  NatsConnectionError,
  NatsError,
  NatsProtocolError,
  NatsRequestError,
  NatsTimeoutError,
} from '../errors.ts'
import { type ConnectPayload, WireEncoder } from '../protocol/encoder.ts'
import type { MsgHeaders, Utf8Decoder } from '../protocol/headers.ts'
import { Nuid } from '../protocol/nuid.ts'
import { NatsParser } from '../protocol/parser.ts'
import {
  validatePublishSubject,
  validateQueueGroup,
  validateSubscribeSubject,
} from '../protocol/scanner.ts'
import {
  AsyncSubscription,
  CallbackSubscription,
  type InternalSubHooks,
  type ManagedSub,
  type MsgCallback,
  NatsMsg,
  type PublishOptions,
  type SubscribeOptions,
} from './subscription.ts'
import { createDefaultTransport } from './transport.ts'

const CLIENT_LANG = 'hyper-nats'
const CLIENT_VERSION = '0.1.0'
const DEFAULT_CONNECT_TIMEOUT_MS = 10_000
const DEFAULT_PING_INTERVAL_MS = 120_000
const DEFAULT_MAX_PINGS_OUT = 2
const DEFAULT_RECONNECT_WAIT_MS = 2_000
const DEFAULT_RECONNECT_JITTER_MS = 100
const DEFAULT_MAX_RECONNECT_ATTEMPTS = 10
const DEFAULT_MAX_RECONNECT_BUF_BYTES = 8_388_608 // 8 MiB
const OUT_BUF_FLUSH_THRESHOLD = 65_536
const DEFAULT_REQUEST_TIMEOUT_MS = 5_000

export type NatsStatusEvent =
  | { readonly kind: 'connected'; readonly server: string }
  | { readonly kind: 'disconnect'; readonly server: string }
  | { readonly kind: 'reconnecting'; readonly server: string; readonly attempt: number }
  | { readonly kind: 'reconnected'; readonly server: string }
  | { readonly kind: 'ldm'; readonly server: string }
  | {
      readonly kind: 'update'
      readonly added: readonly string[]
      readonly removed: readonly string[]
    }
  | { readonly kind: 'error'; readonly error: NatsError }
  | { readonly kind: 'closed' }

export interface RequestOptions {
  readonly timeoutMs?: number
  readonly headers?: MsgHeaders
  readonly signal?: AbortSignal
}

export type RequestManyStrategy =
  | { readonly kind: 'count'; readonly maxMessages: number }
  | { readonly kind: 'sentinel' }
  | { readonly kind: 'jitter'; readonly stallMs: number; readonly maxMessages?: number }

export interface RequestManyOptions {
  readonly strategy: RequestManyStrategy
  readonly maxWaitMs: number
  readonly headers?: MsgHeaders
  readonly signal?: AbortSignal
}

interface PendingPong {
  readonly resolve: () => void
  readonly reject: (err: Error) => void
  readonly timer: ReturnType<typeof setTimeout> | undefined
}

interface PendingRequest {
  readonly resolve: (msg: NatsMsg) => void
  readonly reject: (err: Error) => void
  readonly timer: ReturnType<typeof setTimeout>
  readonly cleanup: () => void
}

function isNonFatalServerErr(msg: string): boolean {
  const lower = msg.toLowerCase()
  return (
    lower.includes('permissions violation for publish') ||
    lower.includes('permissions violation for subscription')
  )
}

function isAuthServerErr(msg: string): boolean {
  const lower = msg.toLowerCase()
  return (
    lower.includes('authorization violation') ||
    lower.includes('user authentication expired') ||
    lower.includes('account authentication expired')
  )
}

function sleep(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    setTimeout(resolve, ms)
  })
}

export class NatsConnection {
  private readonly opts: NatsConnectionOptions
  private readonly transportFactory: NatsTransportFactory
  private readonly randomFn: () => number
  private readonly encoder: WireEncoder
  private readonly decoder: Utf8Decoder
  private readonly nuid: Nuid
  private readonly parser: NatsParser
  private readonly subs: Map<number, ManagedSub>
  private readonly pendingPongs: PendingPong[]
  private readonly pendingRequests: Map<string, PendingRequest>
  private readonly serverPool: ParsedServerUrl[]
  private readonly serverPoolKeys: Set<string>
  private readonly reconnectBuf: Uint8Array[]
  private readonly statusQueue: NatsStatusEvent[]
  private statusWaiter: (() => void) | undefined
  private serverIndex: number
  private reconnectBufBytes: number
  private transport: NatsTransport | undefined
  private currentUrl: ParsedServerUrl | undefined
  private serverInfo: ServerInfo | undefined
  private nextSid: number
  private muxInboxPrefix: string | undefined
  private muxSub: CallbackSubscription | undefined
  private cachedNkey: NKeyPair | undefined
  private seedUsesTls: boolean
  private seedUser: string | undefined
  private seedPass: string | undefined
  private seedToken: string | undefined

  private initialConnectDone: boolean
  private _connectEpoch: number
  private connected: boolean
  private reconnecting: boolean
  private draining: boolean
  private closing: boolean
  private closed: boolean
  private drainPromise: Promise<void> | undefined
  private closePromise: Promise<void> | undefined

  private pingTimer: ReturnType<typeof setInterval> | undefined
  private pingsOut: number
  private handshakeInfoResolve: ((info: ServerInfo) => void) | undefined
  private handshakeInfoReject: ((err: Error) => void) | undefined
  private handshakePongResolve: (() => void) | undefined
  private handshakePongReject: ((err: Error) => void) | undefined
  private handshakeErrReject: ((err: Error) => void) | undefined
  private readonly outBuf: Uint8Array
  private outLen: number
  private flushScheduled: boolean
  private readonly emptyBytes: Uint8Array
  private readonly msgResponder: (
    subject: string,
    payload?: string | Uint8Array,
    opts?: PublishOptions,
  ) => void

  private constructor(opts: NatsConnectionOptions) {
    if (opts.tls !== undefined) {
      validateTlsConfig(opts.tls)
    }
    this.opts = opts
    this.transportFactory = opts.transportFactory ?? createDefaultTransport
    this.randomFn = opts.randomFn ?? Math.random
    this.encoder = new WireEncoder()
    this.decoder = new TextDecoder('utf-8', { fatal: false, ignoreBOM: false })
    this.nuid = new Nuid()
    this.subs = new Map<number, ManagedSub>()
    this.pendingPongs = []
    this.pendingRequests = new Map<string, PendingRequest>()
    this.serverPool = []
    this.serverPoolKeys = new Set<string>()
    this.reconnectBuf = []
    this.statusQueue = []
    this.statusWaiter = undefined
    this.serverIndex = 0
    this.reconnectBufBytes = 0
    this.transport = undefined
    this.currentUrl = undefined
    this.serverInfo = undefined
    this.nextSid = 1
    this.muxInboxPrefix = undefined
    this.muxSub = undefined
    this.cachedNkey = undefined
    this.seedUsesTls = false
    this.seedUser = undefined
    this.seedPass = undefined
    this.seedToken = undefined

    this.initialConnectDone = false
    this._connectEpoch = 0
    this.connected = false
    this.reconnecting = false
    this.draining = false
    this.closing = false
    this.closed = false
    this.drainPromise = undefined
    this.closePromise = undefined

    this.pingTimer = undefined
    this.pingsOut = 0
    this.handshakeInfoResolve = undefined
    this.handshakeInfoReject = undefined
    this.handshakePongResolve = undefined
    this.handshakePongReject = undefined
    this.handshakeErrReject = undefined
    this.outBuf = new Uint8Array(OUT_BUF_FLUSH_THRESHOLD)
    this.outLen = 0
    this.flushScheduled = false
    this.emptyBytes = new Uint8Array(0)
    this.msgResponder = (s, p, o) => {
      this.publish(s, p, o)
      this.flushOutBuf()
    }

    this.parser = new NatsParser({
      onInfo: (jsonText) => this.handleInfo(jsonText),
      onMsg: (subject, sid, reply, data, hdrs) =>
        this.handleMsg(subject, sid, reply, data, hdrs),
      onPing: () => this.handlePing(),
      onPong: () => this.handlePong(),
      onOk: () => {},
      onErr: (message) => this.handleServerErr(message),
    })

    this.initServerPool()
  }

  static async connect(opts: NatsConnectionOptions = {}): Promise<NatsConnection> {
    const nc = new NatsConnection(opts)
    await nc.connectInitial()
    return nc
  }

  private initServerPool(): void {
    const rawServers = this.opts.servers
    const list: string[] =
      rawServers === undefined
        ? ['nats://127.0.0.1:4222']
        : typeof rawServers === 'string'
          ? [rawServers]
          : rawServers.slice()
    if (list.length === 0) {
      list.push('nats://127.0.0.1:4222')
    }
    for (let i = 0; i < list.length; i++) {
      const s = list[i]
      if (s === undefined) continue
      const parsed = parseServerUrl(s)
      if (parsed.scheme === 'tls') {
        this.seedUsesTls = true
      }
      if (this.seedUser === undefined && parsed.user !== undefined) {
        this.seedUser = parsed.user
        this.seedPass = parsed.pass
      }
      if (this.seedToken === undefined && parsed.token !== undefined) {
        this.seedToken = parsed.token
      }
      const key = `${parsed.host}:${parsed.port}`
      if (!this.serverPoolKeys.has(key)) {
        this.serverPoolKeys.add(key)
        this.serverPool.push(parsed)
      }
    }
    if (this.opts.noRandomize !== true && this.serverPool.length > 1) {
      // Fisher-Yates shuffle
      for (let i = this.serverPool.length - 1; i > 0; i--) {
        const j = Math.floor(this.randomFn() * (i + 1))
        const a = this.serverPool[i]
        const b = this.serverPool[j]
        if (a !== undefined && b !== undefined) {
          this.serverPool[i] = b
          this.serverPool[j] = a
        }
      }
    }
  }

  private emitStatus(ev: NatsStatusEvent): void {
    this.statusQueue.push(ev)
    const fn = this.statusWaiter
    if (fn !== undefined) {
      this.statusWaiter = undefined
      fn()
    }
  }

  private resolveTlsConfig(url: ParsedServerUrl): NatsTlsConfig {
    if (this.opts.tls !== undefined) {
      return this.opts.tls
    }
    return url.scheme === 'tls' ? { mode: 'starttls' } : { mode: 'auto' }
  }

  private async connectInitial(): Promise<void> {
    let lastErr: Error | undefined
    for (let i = 0; i < this.serverPool.length; i++) {
      const url = this.serverPool[i]
      if (url === undefined) continue
      this.serverIndex = i
      try {
        await this.dialAndHandshake(url, false)
        this.initialConnectDone = true
        return
      } catch (err) {
        lastErr = err instanceof Error ? err : new Error(String(err))
      }
    }
    this.closed = true
    this.clearSecrets()
    throw (
      lastErr ??
      new NatsConnectionError(ERR_CONNECT_FAILED, 'Failed to connect to any NATS server')
    )
  }

  private async dialAndHandshake(url: ParsedServerUrl, isReconnect: boolean): Promise<void> {
    const tlsConfig = this.resolveTlsConfig(url)
    const connectTimeoutMs = this.opts.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS
    this.parser.reset()

    const transport = await this.transportFactory(url, tlsConfig, connectTimeoutMs)
    this.transport = transport
    this.currentUrl = url

    // Set up INFO waiter BEFORE attaching onData
    const infoPromise = new Promise<ServerInfo>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.handshakeInfoResolve = undefined
        this.handshakeInfoReject = undefined
        reject(
          new NatsTimeoutError(
            ERR_CONNECT_TIMEOUT,
            `Timed out waiting for server INFO from ${url.host}:${url.port} after ${connectTimeoutMs}ms`,
          ),
        )
      }, connectTimeoutMs)
      this.handshakeInfoResolve = (info: ServerInfo) => {
        clearTimeout(timer)
        this.handshakeInfoResolve = undefined
        this.handshakeInfoReject = undefined
        resolve(info)
      }
      this.handshakeInfoReject = (err: Error) => {
        clearTimeout(timer)
        this.handshakeInfoResolve = undefined
        this.handshakeInfoReject = undefined
        reject(err)
      }
    })

    transport.onData((chunk) => {
      if (this.transport !== transport) return
      this.onSocketData(chunk)
    })
    transport.onError((err) => {
      if (this.transport !== transport) return
      this.onSocketError(err)
    })
    transport.onClose((hadError) => {
      if (this.transport !== transport) return
      this.onSocketClose(hadError)
    })

    let info: ServerInfo
    try {
      info = await infoPromise
    } catch (err) {
      if (this.transport === transport) {
        this.transport = undefined
      }
      transport.destroy()
      throw err
    }

    // Handle STARTTLS / auto TLS upgrade
    const serverRequiresTls = info.tls_required === true
    const serverSupportsTls = serverRequiresTls || info.tls_available === true
    if (tlsConfig.mode === 'off') {
      if (serverRequiresTls) {
        if (this.transport === transport) this.transport = undefined
        transport.destroy()
        throw new NatsConnectionError(
          ERR_TLS,
          'Server requires TLS, but client TLS mode is "off"',
        )
      }
    } else if (tlsConfig.mode === 'starttls') {
      if (!serverSupportsTls) {
        if (this.transport === transport) this.transport = undefined
        transport.destroy()
        throw new NatsConnectionError(
          ERR_TLS,
          'Client requires STARTTLS, but server does not advertise TLS support',
        )
      }
      if (transport.upgradeTls !== undefined) {
        try {
          await transport.upgradeTls(tlsConfig, url.host, connectTimeoutMs)
        } catch (err) {
          if (this.transport === transport) this.transport = undefined
          transport.destroy()
          throw err
        }
      }
    } else if (tlsConfig.mode === 'auto' && serverRequiresTls) {
      if (transport.upgradeTls !== undefined) {
        try {
          await transport.upgradeTls(tlsConfig, url.host, connectTimeoutMs)
        } catch (err) {
          if (this.transport === transport) this.transport = undefined
          transport.destroy()
          throw err
        }
      }
    }

    // Build CONNECT payload with auth
    const connectPayload = await this.buildConnectPayload(url, info, tlsConfig)
    const connectFrame = this.encoder.encodeConnect(connectPayload)
    const pingFrame = this.encoder.encodePing()

    // Dedicated handshake PONG slot separate from post-handshake pendingPongs
    const pongPromise = new Promise<void>((resolve, reject) => {
      const clearHandshake = (): void => {
        clearTimeout(timer)
        this.handshakePongResolve = undefined
        this.handshakePongReject = undefined
        this.handshakeErrReject = undefined
      }
      const timer = setTimeout(() => {
        clearHandshake()
        reject(
          new NatsTimeoutError(
            ERR_CONNECT_TIMEOUT,
            `Timed out waiting for CONNECT PONG from ${url.host}:${url.port} after ${connectTimeoutMs}ms`,
          ),
        )
      }, connectTimeoutMs)
      this.handshakeErrReject = (err: Error) => {
        clearHandshake()
        reject(err)
      }
      this.handshakePongResolve = () => {
        clearHandshake()
        resolve()
      }
      this.handshakePongReject = (err: Error) => {
        clearHandshake()
        reject(err)
      }
    })

    this.writeRawFrames(transport, [connectFrame, pingFrame])

    try {
      await pongPromise
    } catch (err) {
      if (this.transport === transport) {
        this.transport = undefined
      }
      transport.destroy()
      throw err
    }

    this.connected = true
    this._connectEpoch++
    this.pingsOut = 0
    this.startPingTimer()

    if (isReconnect) {
      this.replayStateAfterReconnect(transport)
      this.emitStatus({ kind: 'reconnected', server: `${url.host}:${url.port}` })
    } else {
      this.emitStatus({ kind: 'connected', server: `${url.host}:${url.port}` })
    }
  }

  private async buildConnectPayload(
    url: ParsedServerUrl,
    info: ServerInfo,
    tlsConfig: NatsTlsConfig,
  ): Promise<ConnectPayload> {
    const auth: NatsAuthConfig = this.opts.auth ?? { kind: 'none' }
    let authToken: string | undefined = url.token
    let user: string | undefined = url.user
    let pass: string | undefined = url.pass
    let jwt: string | undefined
    let nkey: string | undefined
    let sig: string | undefined

    if (auth.kind === 'token') {
      authToken = auth.token
    } else if (auth.kind === 'userpass') {
      user = auth.user
      pass = auth.pass
    } else if (auth.kind === 'nkey') {
      const kp = this.getOrCreateNKey(auth.seed)
      nkey = kp.getPublicKey()
      if (info.nonce !== undefined && info.nonce.length > 0) {
        sig = kp.signNonceBase64Url(info.nonce)
      }
    } else if (auth.kind === 'jwt') {
      const jwtVal = auth.jwt
      jwt = typeof jwtVal === 'function' ? await jwtVal() : jwtVal
      const kp = this.getOrCreateNKey(auth.seed)
      if (info.nonce !== undefined && info.nonce.length > 0) {
        sig = kp.signNonceBase64Url(info.nonce)
      }
    } else if (auth.kind === 'creds') {
      const credsVal = auth.creds
      const rawCreds = typeof credsVal === 'function' ? await credsVal() : credsVal
      const parsed = parseCreds(rawCreds)
      jwt = parsed.jwt
      const kp = NKeyPair.fromSeed(parsed.seed)
      try {
        if (info.nonce !== undefined && info.nonce.length > 0) {
          sig = kp.signNonceBase64Url(info.nonce)
        }
      } finally {
        kp.clear()
      }
    }

    return {
      verbose: false,
      pedantic: false,
      tls_required: tlsConfig.mode !== 'off' && (info.tls_required === true || tlsConfig.mode === 'starttls' || tlsConfig.mode === 'tls-first'),
      auth_token: authToken,
      user,
      pass,
      name: this.opts.name,
      lang: CLIENT_LANG,
      version: CLIENT_VERSION,
      protocol: 1,
      echo: this.opts.noEcho === true ? false : true,
      sig,
      jwt,
      nkey,
      no_responders: true,
      headers: true,
    }
  }

  private getOrCreateNKey(seed: string | Uint8Array): NKeyPair {
    if (this.cachedNkey === undefined) {
      this.cachedNkey = NKeyPair.fromSeed(seed)
    }
    return this.cachedNkey
  }

  private replayStateAfterReconnect(transport: NatsTransport): void {
    const frames: Uint8Array[] = []
    // 1. Replay all active SUBs (and remaining UNSUB limits)
    for (const sub of this.subs.values()) {
      if (sub.closed) continue
      frames.push(this.encoder.encodeSub(sub.subject, sub.sid, sub.queue))
      const rem = sub.remainingMax
      if (rem !== undefined && rem > 0) {
        frames.push(this.encoder.encodeUnsub(sub.sid, rem))
      }
    }
    // 2. Flush reconnectBuf
    for (let i = 0; i < this.reconnectBuf.length; i++) {
      const f = this.reconnectBuf[i]
      if (f !== undefined) {
        frames.push(f)
      }
    }
    this.reconnectBuf.length = 0
    this.reconnectBufBytes = 0

    if (frames.length > 0) {
      this.writeRawFrames(transport, frames)
    }
  }

  private writeRawFrames(transport: NatsTransport, frames: readonly Uint8Array[]): void {
    try {
      transport.cork()
      for (let i = 0; i < frames.length; i++) {
        const frame = frames[i]
        if (frame !== undefined && frame.length > 0) {
          transport.write(frame)
        }
      }
    } finally {
      transport.uncork()
    }
  }

  private flushOutBuf(): void {
    this.flushScheduled = false
    if (this.outLen === 0) return
    const transport = this.transport
    if (!this.connected || transport === undefined) {
      this.outLen = 0
      return
    }
    const chunk = this.outBuf.slice(0, this.outLen)
    this.outLen = 0
    transport.write(chunk)
  }

  private enqueueFrame(view: Uint8Array, immediate = false): void {
    if (this.closed) {
      throw new NatsConnectionError(ERR_DRAINING_OR_CLOSED, 'Connection is closed')
    }
    const transport = this.transport
    if (this.connected && transport !== undefined) {
      const len = view.length
      if (len === 0) return
      if (len >= this.outBuf.length) {
        this.flushOutBuf()
        transport.write(view.slice())
        return
      }
      if (this.outLen + len > this.outBuf.length) {
        this.flushOutBuf()
      }
      this.outBuf.set(view, this.outLen)
      this.outLen += len
      if (immediate || this.outLen >= this.outBuf.length) {
        this.flushOutBuf()
      } else if (!this.flushScheduled) {
        this.flushScheduled = true
        queueMicrotask(() => this.flushOutBuf())
      }
      return
    }
    // Buffer during reconnect
    const maxBuf = this.opts.maxReconnectBufBytes ?? DEFAULT_MAX_RECONNECT_BUF_BYTES
    if (this.reconnectBufBytes + view.length > maxBuf) {
      throw new NatsConnectionError(
        ERR_RECONNECT_BUF_FULL,
        `Reconnect buffer limit (${maxBuf} bytes) exceeded`,
      )
    }
    this.reconnectBuf.push(view.slice())
    this.reconnectBufBytes += view.length
  }

  private sendFrame(frame: Uint8Array): void {
    this.enqueueFrame(frame, false)
  }

  private rejectHandshake(err: Error): void {
    if (this.handshakeInfoReject !== undefined) {
      this.handshakeInfoReject(err)
    } else if (this.handshakeErrReject !== undefined) {
      this.handshakeErrReject(err)
    } else if (this.handshakePongReject !== undefined) {
      this.handshakePongReject(err)
    }
  }

  private onSocketData(chunk: Uint8Array): void {
    try {
      this.parser.feed(chunk)
    } catch (err) {
      const protoErr =
        err instanceof NatsProtocolError
          ? err
          : new NatsProtocolError(
              ERR_SERVER_ERR,
              err instanceof Error ? err.message : String(err),
              true,
              { cause: err },
            )
      this.rejectHandshake(protoErr)
      this.emitStatus({ kind: 'error', error: protoErr })
      this.handleTransportDisconnect(protoErr)
    }
  }

  private onSocketError(err: Error): void {
    const connErr =
      err instanceof NatsError
        ? err
        : new NatsConnectionError(ERR_DISCONNECTED, err.message, { cause: err })
    this.rejectHandshake(connErr)
  }

  private onSocketClose(_hadError: boolean): void {
    this.rejectHandshake(
      new NatsConnectionError(ERR_DISCONNECTED, 'Socket closed during handshake'),
    )
    this.handleTransportDisconnect(
      new NatsConnectionError(ERR_DISCONNECTED, 'Connection closed by server'),
    )
  }

  private handleInfo(jsonText: string): void {
    const info = parseServerInfo(jsonText)
    this.serverInfo = info
    this.parser.setMaxPayload(info.max_payload)

    // Merge discovered connect_urls, inheriting TLS scheme & seed credentials for bare host:port entries
    if (info.connect_urls !== undefined && info.connect_urls.length > 0) {
      const added: string[] = []
      for (let i = 0; i < info.connect_urls.length; i++) {
        const rawUrl = info.connect_urls[i]
        if (rawUrl === undefined) continue
        try {
          const trimmed = rawUrl.trim()
          const hasExplicitScheme = trimmed.indexOf('://') !== -1
          const hasExplicitCreds = trimmed.indexOf('@') !== -1
          const parsed = parseServerUrl(trimmed)
          const inheritedScheme: 'nats' | 'tls' =
            !hasExplicitScheme && (this.seedUsesTls || this.currentUrl?.scheme === 'tls')
              ? 'tls'
              : parsed.scheme
          const normalized: ParsedServerUrl = {
            scheme: inheritedScheme,
            host: parsed.host,
            port: parsed.port,
            user: hasExplicitCreds ? parsed.user : (parsed.user ?? this.currentUrl?.user ?? this.seedUser),
            pass: hasExplicitCreds ? parsed.pass : (parsed.pass ?? this.currentUrl?.pass ?? this.seedPass),
            token: hasExplicitCreds ? parsed.token : (parsed.token ?? this.currentUrl?.token ?? this.seedToken),
            raw: parsed.raw,
          }
          const key = `${normalized.host}:${normalized.port}`
          if (!this.serverPoolKeys.has(key)) {
            this.serverPoolKeys.add(key)
            this.serverPool.push(normalized)
            added.push(key)
          }
        } catch {
          // Ignore malformed advertised URL
        }
      }
      if (added.length > 0) {
        this.emitStatus({ kind: 'update', added, removed: [] })
      }
    }

    if (this.handshakeInfoResolve !== undefined) {
      this.handshakeInfoResolve(info)
      return
    }

    // Mid-connection INFO: check for Lame Duck Mode (LDM)
    if (info.ldm === true && this.currentUrl !== undefined) {
      const server = `${this.currentUrl.host}:${this.currentUrl.port}`
      this.emitStatus({ kind: 'ldm', server })
      if (this.opts.reconnect !== false && this.serverPool.length > 1) {
        this.handleTransportDisconnect(
          new NatsConnectionError(ERR_DISCONNECTED, 'Server entered lame-duck mode'),
        )
      }
    }
  }

  private handleMsg(
    subject: string,
    sid: number,
    reply: string | undefined,
    data: Uint8Array,
    hdrs: MsgHeaders | undefined,
  ): void {
    const sub = this.subs.get(sid)
    if (sub === undefined) return
    const msg = new NatsMsg(subject, sid, reply, data, hdrs, this.decoder, this.msgResponder)
    sub.deliver(msg)
    if (sub.closed) {
      this.subs.delete(sid)
    }
  }

  private handlePing(): void {
    const transport = this.transport
    if (transport !== undefined && !this.closed) {
      if (this.connected) {
        this.enqueueFrame(this.encoder.encodePong(), true)
      } else {
        transport.write(this.encoder.encodePong())
      }
    }
  }

  private handlePong(): void {
    this.pingsOut = 0
    if (this.handshakePongResolve !== undefined) {
      const fn = this.handshakePongResolve
      fn()
      return
    }
    const pending = this.pendingPongs.shift()
    if (pending !== undefined) {
      if (pending.timer !== undefined) {
        clearTimeout(pending.timer)
      }
      pending.resolve()
    }
  }

  private handleServerErr(message: string): void {
    if (isNonFatalServerErr(message)) {
      const err = new NatsProtocolError(ERR_SERVER_ERR, message, false)
      this.emitStatus({ kind: 'error', error: err })
      return
    }
    const err = isAuthServerErr(message)
      ? new NatsConnectionError(ERR_AUTH_FAILED, message)
      : new NatsProtocolError(ERR_SERVER_ERR, message, true)
    if (this.handshakeErrReject !== undefined) {
      this.handshakeErrReject(err)
      return
    }
    this.emitStatus({ kind: 'error', error: err })
    this.handleTransportDisconnect(err)
  }

  private startPingTimer(): void {
    this.stopPingTimer()
    const intervalMs = this.opts.pingIntervalMs ?? DEFAULT_PING_INTERVAL_MS
    if (intervalMs <= 0) return
    const maxPingsOut = this.opts.maxPingsOut ?? DEFAULT_MAX_PINGS_OUT
    this.pingTimer = setInterval(() => {
      if (!this.connected || this.transport === undefined) return
      this.pingsOut++
      if (this.pingsOut > maxPingsOut) {
        this.handleTransportDisconnect(
          new NatsTimeoutError(
            ERR_REQUEST_TIMEOUT,
            `Stale connection: ${this.pingsOut} pings unanswered`,
          ),
        )
        return
      }
      const ping = this.encoder.encodePing()
      this.transport.write(ping)
    }, intervalMs)
  }

  private stopPingTimer(): void {
    if (this.pingTimer !== undefined) {
      clearInterval(this.pingTimer)
      this.pingTimer = undefined
    }
  }

  private handleTransportDisconnect(reason: Error): void {
    const wasConnected = this.connected
    this.connected = false
    this.outLen = 0
    this.flushScheduled = false
    this.stopPingTimer()
    this.parser.reset()

    if (this.transport !== undefined) {
      const t = this.transport
      this.transport = undefined
      t.destroy()
    }

    this.rejectHandshake(reason)

    // Fail pending pongs
    while (this.pendingPongs.length > 0) {
      const p = this.pendingPongs.shift()
      if (p !== undefined) {
        if (p.timer !== undefined) clearTimeout(p.timer)
        p.reject(reason)
      }
    }

    // Never spawn reconnect loop or finalizeClosed while connectInitial() is still iterating seeds
    if (!this.initialConnectDone) {
      return
    }

    if (wasConnected && this.currentUrl !== undefined) {
      this.emitStatus({
        kind: 'disconnect',
        server: `${this.currentUrl.host}:${this.currentUrl.port}`,
      })
    }

    if (this.closing || this.closed || this.draining || this.opts.reconnect === false) {
      this.finalizeClosed(reason)
      return
    }

    if (!this.reconnecting) {
      void this.runReconnectLoop()
    }
  }

  private async runReconnectLoop(): Promise<void> {
    this.reconnecting = true
    const maxAttempts = this.opts.maxReconnectAttempts ?? DEFAULT_MAX_RECONNECT_ATTEMPTS
    const baseWaitMs = this.opts.reconnectTimeWaitMs ?? DEFAULT_RECONNECT_WAIT_MS
    const jitterMs = this.opts.reconnectJitterMs ?? DEFAULT_RECONNECT_JITTER_MS
    let attempt = 0

    try {
      while (!this.closing && !this.closed && !this.draining) {
        if (maxAttempts >= 0 && attempt >= maxAttempts) {
          this.finalizeClosed(
            new NatsConnectionError(
              ERR_MAX_RECONNECTS,
              `Exhausted ${maxAttempts} reconnect attempts`,
            ),
          )
          return
        }
        attempt++
        this.serverIndex = (this.serverIndex + 1) % this.serverPool.length
        const target = this.serverPool[this.serverIndex]
        if (target === undefined) break

        this.emitStatus({
          kind: 'reconnecting',
          server: `${target.host}:${target.port}`,
          attempt,
        })

        const delayMs = baseWaitMs + Math.floor(this.randomFn() * jitterMs)
        if (delayMs > 0) {
          await sleep(delayMs)
        }
        if (this.closing || this.closed || this.draining) {
          return
        }

        try {
          await this.dialAndHandshake(target, true)
          return
        } catch {
          // Continue to next server/attempt
        }
      }
    } finally {
      this.reconnecting = false
    }
  }

  private finalizeClosed(reason?: Error): void {
    if (this.closed) return
    this.closed = true
    this.connected = false
    this.outLen = 0
    this.flushScheduled = false
    this.stopPingTimer()
    this.clearSecrets()

    const closeErr =
      reason ?? new NatsConnectionError(ERR_DRAINING_OR_CLOSED, 'Connection closed')

    for (const req of this.pendingRequests.values()) {
      clearTimeout(req.timer)
      req.cleanup()
      req.reject(closeErr)
    }
    this.pendingRequests.clear()

    for (const sub of this.subs.values()) {
      sub.closeInternal()
    }
    this.subs.clear()
    this.reconnectBuf.length = 0
    this.reconnectBufBytes = 0

    this.emitStatus({ kind: 'closed' })
  }

  private clearSecrets(): void {
    if (this.cachedNkey !== undefined) {
      this.cachedNkey.clear()
      this.cachedNkey = undefined
    }
  }

  get connectEpoch(): number {
    return this._connectEpoch
  }

  isConnected(): boolean {
    return this.connected && !this.closed
  }

  isClosed(): boolean {
    return this.closed
  }

  isDraining(): boolean {
    return this.draining
  }

  getServer(): string | undefined {
    if (this.currentUrl === undefined) return undefined
    return `${this.currentUrl.host}:${this.currentUrl.port}`
  }

  getServerInfo(): ServerInfo | undefined {
    return this.serverInfo
  }

  nextNuid(): string {
    return this.nuid.next()
  }

  async *status(): AsyncGenerator<NatsStatusEvent, void, undefined> {
    while (true) {
      const next = this.statusQueue.shift()
      if (next !== undefined) {
        yield next
        if (next.kind === 'closed') return
        continue
      }
      if (this.closed) return
      await new Promise<void>((resolve) => {
        this.statusWaiter = resolve
      })
    }
  }

  publish(subject: string, payload?: string | Uint8Array, opts?: PublishOptions): void {
    if (this.closed || this.closing) {
      throw new NatsConnectionError(ERR_DRAINING_OR_CLOSED, 'Cannot publish on closed connection')
    }
    validatePublishSubject(subject)
    const reply = opts?.reply
    if (reply !== undefined && reply.length > 0) {
      validatePublishSubject(reply)
    }
    const bytes =
      payload === undefined
        ? this.emptyBytes
        : typeof payload === 'string'
          ? this.encoder.encodeUtf8(payload)
          : payload

    const maxPayload = this.serverInfo?.max_payload ?? 1_048_576
    const hdrs = opts?.headers
    if (hdrs !== undefined && (hdrs.size > 0 || hdrs.status !== undefined)) {
      const encoded = this.encoder.encodeHpubView(subject, hdrs, bytes, reply)
      if (encoded.wirePayloadBytes > maxPayload) {
        throw new NatsProtocolError(
          ERR_MAX_PAYLOAD,
          `Payload + headers (${encoded.wirePayloadBytes} bytes) exceeds server max_payload (${maxPayload})`,
          false,
        )
      }
      this.enqueueFrame(encoded.frame, false)
      return
    }

    if (bytes.length > maxPayload) {
      throw new NatsProtocolError(
        ERR_MAX_PAYLOAD,
        `Payload (${bytes.length} bytes) exceeds server max_payload (${maxPayload})`,
        false,
      )
    }
    const frame = this.encoder.encodePubView(subject, bytes, reply)
    this.enqueueFrame(frame, false)
  }

  private createSubHooks(): InternalSubHooks {
    return {
      onUnsubscribe: (sid: number, maxMsgs?: number) => {
        if (maxMsgs === undefined) {
          this.subs.delete(sid)
        }
        if (this.connected && !this.closed && !this.closing) {
          const frame = this.encoder.encodeUnsub(sid, maxMsgs)
          try {
            this.sendFrame(frame)
          } catch {
            // Ignore send failure during teardown
          }
        }
      },
      onFlush: () => this.flushInternal(DEFAULT_REQUEST_TIMEOUT_MS),
    }
  }

  subscribe(subject: string, opts: SubscribeOptions = {}): AsyncSubscription {
    if (this.closed || this.closing || this.draining) {
      throw new NatsConnectionError(
        ERR_DRAINING_OR_CLOSED,
        'Cannot subscribe while connection is draining or closed',
      )
    }
    validateSubscribeSubject(subject)
    if (opts.queue !== undefined && opts.queue.length > 0) {
      validateQueueGroup(opts.queue)
    }
    const sid = this.nextSid
    this.nextSid++
    const sub = new AsyncSubscription(sid, subject, opts, this.createSubHooks())
    this.subs.set(sid, sub)
    if (this.connected) {
      this.sendFrame(this.encoder.encodeSub(subject, sid, opts.queue))
      if (opts.max !== undefined && opts.max > 0) {
        this.sendFrame(this.encoder.encodeUnsub(sid, opts.max))
      }
    }
    return sub
  }

  subscribeCallback(
    subject: string,
    handler: MsgCallback,
    opts: SubscribeOptions = {},
  ): CallbackSubscription {
    if (this.closed || this.closing || this.draining) {
      throw new NatsConnectionError(
        ERR_DRAINING_OR_CLOSED,
        'Cannot subscribe while connection is draining or closed',
      )
    }
    validateSubscribeSubject(subject)
    if (opts.queue !== undefined && opts.queue.length > 0) {
      validateQueueGroup(opts.queue)
    }
    const sid = this.nextSid
    this.nextSid++
    const sub = new CallbackSubscription(
      sid,
      subject,
      handler,
      opts,
      this.createSubHooks(),
      (err) => {
        const natsErr =
          err instanceof NatsError
            ? err
            : new NatsError(ERR_SERVER_ERR, err.message, { cause: err })
        this.emitStatus({ kind: 'error', error: natsErr })
      },
    )
    this.subs.set(sid, sub)
    if (this.connected) {
      this.sendFrame(this.encoder.encodeSub(subject, sid, opts.queue))
      if (opts.max !== undefined && opts.max > 0) {
        this.sendFrame(this.encoder.encodeUnsub(sid, opts.max))
      }
    }
    return sub
  }

  private ensureMuxSubscription(): string {
    if (this.muxInboxPrefix !== undefined && this.muxSub !== undefined && !this.muxSub.closed) {
      return this.muxInboxPrefix
    }
    const basePrefix = this.opts.inboxPrefix ?? '_INBOX'
    const prefix = `${basePrefix}.${this.nuid.next()}`
    this.muxInboxPrefix = prefix
    this.muxSub = this.subscribeCallback(`${prefix}.*`, (msg) => {
      const token = msg.subject.slice(prefix.length + 1)
      const pending = this.pendingRequests.get(token)
      if (pending === undefined) return
      this.pendingRequests.delete(token)
      clearTimeout(pending.timer)
      pending.cleanup()
      if (msg.headers?.status === 503 && msg.data.length === 0) {
        pending.reject(
          new NatsRequestError(
            ERR_NO_RESPONDERS,
            503,
            `No responders available for subject "${msg.subject}"`,
          ),
        )
        return
      }
      pending.resolve(msg)
    })
    return prefix
  }

  request(
    subject: string,
    payload?: string | Uint8Array,
    opts: RequestOptions = {},
  ): Promise<NatsMsg> {
    if (this.closed || this.closing || this.draining) {
      return Promise.reject(
        new NatsConnectionError(
          ERR_DRAINING_OR_CLOSED,
          'Cannot send request while connection is draining or closed',
        ),
      )
    }
    if (opts.signal?.aborted === true) {
      return Promise.reject(new NatsTimeoutError(ERR_ABORTED, 'Request aborted'))
    }
    validatePublishSubject(subject)
    const timeoutMs = opts.timeoutMs ?? DEFAULT_REQUEST_TIMEOUT_MS
    const prefix = this.ensureMuxSubscription()
    const token = this.nuid.next()
    const replyInbox = `${prefix}.${token}`

    return new Promise<NatsMsg>((resolve, reject) => {
      let abortCleanup = (): void => {}
      const timer = setTimeout(() => {
        if (this.pendingRequests.delete(token)) {
          abortCleanup()
          reject(
            new NatsTimeoutError(
              ERR_REQUEST_TIMEOUT,
              `Request to "${subject}" timed out after ${timeoutMs}ms`,
            ),
          )
        }
      }, timeoutMs)

      if (opts.signal !== undefined) {
        const sig = opts.signal
        const onAbort = (): void => {
          if (this.pendingRequests.delete(token)) {
            clearTimeout(timer)
            reject(new NatsTimeoutError(ERR_ABORTED, `Request to "${subject}" aborted`))
          }
        }
        sig.addEventListener('abort', onAbort, { once: true })
        abortCleanup = () => {
          sig.removeEventListener('abort', onAbort)
        }
      }

      this.pendingRequests.set(token, {
        resolve,
        reject,
        timer,
        cleanup: abortCleanup,
      })

      try {
        this.publish(subject, payload, { reply: replyInbox, headers: opts.headers })
        this.flushOutBuf()
      } catch (err) {
        if (this.pendingRequests.delete(token)) {
          clearTimeout(timer)
          abortCleanup()
          reject(err instanceof Error ? err : new Error(String(err)))
        }
      }
    })
  }

  async *requestMany(
    subject: string,
    payload: string | Uint8Array | undefined,
    opts: RequestManyOptions,
  ): AsyncGenerator<NatsMsg, void, undefined> {
    if (this.closed || this.closing || this.draining) {
      throw new NatsConnectionError(
        ERR_DRAINING_OR_CLOSED,
        'Cannot send requestMany while connection is draining or closed',
      )
    }
    validatePublishSubject(subject)
    const basePrefix = this.opts.inboxPrefix ?? '_INBOX'
    const inbox = `${basePrefix}.${this.nuid.next()}`
    const maxMsgs =
      opts.strategy.kind === 'count'
        ? opts.strategy.maxMessages
        : opts.strategy.kind === 'jitter'
          ? opts.strategy.maxMessages
          : undefined

    const sub = this.subscribe(inbox, { max: maxMsgs, signal: opts.signal })
    let waitTimer: ReturnType<typeof setTimeout> | undefined
    let stallTimer: ReturnType<typeof setTimeout> | undefined

    const stopSub = (): void => {
      if (waitTimer !== undefined) {
        clearTimeout(waitTimer)
        waitTimer = undefined
      }
      if (stallTimer !== undefined) {
        clearTimeout(stallTimer)
        stallTimer = undefined
      }
      sub.unsubscribe()
    }

    waitTimer = setTimeout(stopSub, opts.maxWaitMs)

    try {
      this.publish(subject, payload, { reply: inbox, headers: opts.headers })
      let count = 0
      for await (const msg of sub) {
        if (msg.headers?.status === 503 && msg.data.length === 0) {
          throw new NatsRequestError(
            ERR_NO_RESPONDERS,
            503,
            `No responders available for subject "${subject}"`,
          )
        }
        if (opts.strategy.kind === 'sentinel' && msg.data.length === 0) {
          break
        }
        yield msg
        count++
        if (opts.strategy.kind === 'count' && count >= opts.strategy.maxMessages) {
          break
        }
        if (opts.strategy.kind === 'jitter') {
          if (opts.strategy.maxMessages !== undefined && count >= opts.strategy.maxMessages) {
            break
          }
          if (stallTimer !== undefined) {
            clearTimeout(stallTimer)
          }
          stallTimer = setTimeout(stopSub, opts.strategy.stallMs)
        }
      }
    } finally {
      stopSub()
    }
  }

  flush(timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS): Promise<void> {
    if (this.closed || this.closing) {
      return Promise.reject(
        new NatsConnectionError(ERR_DRAINING_OR_CLOSED, 'Cannot flush closed connection'),
      )
    }
    return this.flushInternal(timeoutMs)
  }

  private flushInternal(timeoutMs: number): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const entry: PendingPong = {
        resolve,
        reject,
        timer: setTimeout(() => {
          const idx = this.pendingPongs.indexOf(entry)
          if (idx !== -1) {
            this.pendingPongs.splice(idx, 1)
          }
          reject(
            new NatsTimeoutError(
              ERR_REQUEST_TIMEOUT,
              `Flush timed out after ${timeoutMs}ms`,
            ),
          )
        }, timeoutMs),
      }
      this.pendingPongs.push(entry)
      try {
        this.enqueueFrame(this.encoder.encodePing(), true)
      } catch (err) {
        const idx = this.pendingPongs.indexOf(entry)
        if (idx !== -1) {
          this.pendingPongs.splice(idx, 1)
        }
        if (entry.timer !== undefined) clearTimeout(entry.timer)
        reject(err instanceof Error ? err : new Error(String(err)))
      }
    })
  }

  drain(): Promise<void> {
    if (this.drainPromise !== undefined) {
      return this.drainPromise
    }
    if (this.closed) {
      return Promise.resolve()
    }
    this.draining = true
    this.drainPromise = this.runDrain()
    return this.drainPromise
  }

  private async runDrain(): Promise<void> {
    // 1. Send UNSUB for all active subscriptions
    const activeSubs: ManagedSub[] = []
    for (const sub of this.subs.values()) {
      activeSubs.push(sub)
      if (!sub.closed && this.connected) {
        try {
          this.sendFrame(this.encoder.encodeUnsub(sub.sid))
        } catch {
          // Ignore send errors
        }
      }
    }

    // 2. Flush so server stops delivering new messages
    if (this.connected) {
      try {
        await this.flushInternal(DEFAULT_REQUEST_TIMEOUT_MS)
      } catch {
        // Proceed with drain even if flush fails
      }
    }

    // 3. Close subs (allowing buffered msgs to drain & handlers to publish replies/acks!)
    for (let i = 0; i < activeSubs.length; i++) {
      const sub = activeSubs[i]
      if (sub !== undefined) {
        sub.closeInternal()
      }
    }
    await Promise.all(activeSubs.map((s) => s.waitDrained()))

    // 4. Final flush for any replies/acks published by handlers during drain
    if (this.connected) {
      try {
        await this.flushInternal(DEFAULT_REQUEST_TIMEOUT_MS)
      } catch {
        // Ignore final flush timeout
      }
    }

    // 5. Close cleanly
    await this.close()
  }

  close(): Promise<void> {
    if (this.closePromise !== undefined) {
      return this.closePromise
    }
    if (this.closed) {
      return Promise.resolve()
    }
    this.closing = true
    this.closePromise = new Promise<void>((resolve) => {
      const transport = this.transport
      this.transport = undefined
      if (transport !== undefined) {
        transport.end(() => {
          transport.destroy()
          this.finalizeClosed()
          resolve()
        })
      } else {
        this.finalizeClosed()
        resolve()
      }
    })
    return this.closePromise
  }

  [Symbol.asyncDispose](): Promise<void> {
    if (this.closed || this.closing) {
      return this.close()
    }
    return this.drain()
  }
}

export function connect(opts?: NatsConnectionOptions): Promise<NatsConnection> {
  return NatsConnection.connect(opts)
}
