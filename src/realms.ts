import type { Shared } from '@hyperts/threads'
import {
  connect,
  type NatsAuthConfig,
  type NatsConnection,
  type NatsConnectionOptions,
  type NatsTlsConfig,
  type NatsTlsVerification,
} from './index.ts'

export type RealmNatsAuthConfig =
  | { readonly kind: 'none' }
  | { readonly kind: 'token'; readonly token: string }
  | { readonly kind: 'userpass'; readonly user: string; readonly pass: string }
  | { readonly kind: 'nkey'; readonly seed: string }
  | { readonly kind: 'jwt'; readonly jwt: string; readonly seed: string }
  | { readonly kind: 'creds'; readonly creds: string }

export type RealmNatsTlsConfig =
  | { readonly mode: 'off' }
  | {
      readonly mode: 'auto'
      readonly ca?: string
      readonly cert?: string
      readonly key?: string
      readonly servername?: string
      readonly verification?: NatsTlsVerification
      readonly rejectUnauthorized?: boolean
    }
  | {
      readonly mode: 'starttls'
      readonly ca?: string
      readonly cert?: string
      readonly key?: string
      readonly servername?: string
      readonly verification?: NatsTlsVerification
      readonly rejectUnauthorized?: boolean
    }
  | {
      readonly mode: 'tls-first'
      readonly ca?: string
      readonly cert?: string
      readonly key?: string
      readonly servername?: string
      readonly verification?: NatsTlsVerification
      readonly rejectUnauthorized?: boolean
    }

export interface RealmNatsConfig {
  readonly servers: readonly string[]
  readonly name?: string
  readonly tls?: RealmNatsTlsConfig
  readonly auth?: RealmNatsAuthConfig
  readonly reconnect?: boolean
  readonly maxReconnectAttempts?: number
  readonly reconnectTimeWaitMs?: number
  readonly reconnectJitterMs?: number
  readonly pingIntervalMs?: number
  readonly maxPingsOut?: number
  readonly connectTimeoutMs?: number
  readonly maxReconnectBufBytes?: number
  readonly noRandomize?: boolean
  readonly noEcho?: boolean
  readonly inboxPrefix?: string
}

export class NatsRealmHandle {
  private readonly config: Shared<RealmNatsConfig> | RealmNatsConfig
  private conn: NatsConnection | undefined
  private connecting: Promise<NatsConnection> | undefined

  constructor(config: Shared<RealmNatsConfig> | RealmNatsConfig) {
    this.config = config
    this.conn = undefined
    this.connecting = undefined
  }

  private toOptions(): NatsConnectionOptions {
    const cfg = this.config
    let servers: string | string[] | undefined
    if (typeof cfg.servers === 'string') {
      servers = cfg.servers
    } else if (cfg.servers !== undefined) {
      const list: string[] = []
      for (let i = 0; i < cfg.servers.length; i++) {
        const s = cfg.servers[i]
        if (s !== undefined) list.push(s)
      }
      servers = list
    }

    let auth: NatsAuthConfig | undefined
    if (cfg.auth !== undefined) {
      const a = cfg.auth
      if (a.kind === 'none') {
        auth = { kind: 'none' }
      } else if (a.kind === 'token') {
        auth = { kind: 'token', token: a.token }
      } else if (a.kind === 'userpass') {
        auth = { kind: 'userpass', user: a.user, pass: a.pass }
      } else if (a.kind === 'nkey') {
        auth = { kind: 'nkey', seed: a.seed }
      } else if (a.kind === 'jwt') {
        auth = { kind: 'jwt', jwt: a.jwt, seed: a.seed }
      } else {
        auth = { kind: 'creds', creds: a.creds }
      }
    }

    let tls: NatsTlsConfig | undefined
    if (cfg.tls !== undefined) {
      const t = cfg.tls
      if (t.mode === 'off') {
        tls = { mode: 'off' }
      } else if (t.mode === 'auto') {
        tls = {
          mode: 'auto',
          ca: t.ca,
          cert: t.cert,
          key: t.key,
          servername: t.servername,
          verification: t.verification,
          rejectUnauthorized: t.rejectUnauthorized,
        }
      } else if (t.mode === 'starttls') {
        tls = {
          mode: 'starttls',
          ca: t.ca,
          cert: t.cert,
          key: t.key,
          servername: t.servername,
          verification: t.verification,
          rejectUnauthorized: t.rejectUnauthorized,
        }
      } else {
        tls = {
          mode: 'tls-first',
          ca: t.ca,
          cert: t.cert,
          key: t.key,
          servername: t.servername,
          verification: t.verification,
          rejectUnauthorized: t.rejectUnauthorized,
        }
      }
    }

    return {
      servers,
      name: cfg.name,
      tls,
      auth,
      reconnect: cfg.reconnect,
      maxReconnectAttempts: cfg.maxReconnectAttempts,
      reconnectTimeWaitMs: cfg.reconnectTimeWaitMs,
      reconnectJitterMs: cfg.reconnectJitterMs,
      pingIntervalMs: cfg.pingIntervalMs,
      maxPingsOut: cfg.maxPingsOut,
      connectTimeoutMs: cfg.connectTimeoutMs,
      maxReconnectBufBytes: cfg.maxReconnectBufBytes,
      noRandomize: cfg.noRandomize,
      noEcho: cfg.noEcho,
      inboxPrefix: cfg.inboxPrefix,
    }
  }

  async connect(): Promise<NatsConnection> {
    if (this.conn !== undefined && !this.conn.isClosed()) {
      return this.conn
    }
    if (this.connecting !== undefined) {
      return this.connecting
    }
    const promise = connect(this.toOptions())
    this.connecting = promise
    try {
      const nc = await promise
      this.conn = nc
      return nc
    } finally {
      this.connecting = undefined
    }
  }

  getConnection(): NatsConnection | undefined {
    return this.conn
  }

  async drain(): Promise<void> {
    const nc = this.conn
    this.conn = undefined
    if (nc !== undefined && !nc.isClosed()) {
      await nc.drain()
    }
  }

  async close(): Promise<void> {
    const nc = this.conn
    this.conn = undefined
    if (nc !== undefined && !nc.isClosed()) {
      await nc.close()
    }
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.drain()
  }
}
