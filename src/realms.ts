import type { Shared } from '@hyperts/threads'
import {
  connect,
  type NatsAuthConfig,
  type NatsConnection,
  type NatsConnectionOptions,
  type NatsTlsConfig,
} from './index.ts'

export interface RealmNatsConfig {
  readonly servers: readonly string[]
  readonly name?: string
  readonly tls?: NatsTlsConfig
  readonly auth?: NatsAuthConfig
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
    return {
      servers: cfg.servers,
      name: cfg.name,
      tls: cfg.tls,
      auth: cfg.auth,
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
