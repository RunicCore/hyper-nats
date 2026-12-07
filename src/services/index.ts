import type { NatsConnection } from '../connection/connection.ts'
import type { CallbackSubscription, NatsMsg } from '../connection/subscription.ts'
import { MsgHeaders } from '../protocol/headers.ts'
import {
  validateQueueGroup,
  validateSemver,
  validateServiceName,
  validateSubscribeSubject,
} from '../protocol/scanner.ts'

export interface ServiceConfig {
  readonly name: string
  readonly version: string
  readonly description?: string
  readonly metadata?: Readonly<Record<string, string>>
  readonly queueGroup?: string
}

export interface EndpointOptions {
  readonly subject?: string
  readonly queueGroup?: string
  readonly metadata?: Readonly<Record<string, string>>
}

export type ServiceHandler = (msg: NatsMsg) => void | Promise<void>

export interface EndpointInfo {
  readonly name: string
  readonly subject: string
  readonly queue_group: string
  readonly metadata?: Readonly<Record<string, string>>
}

export interface EndpointStats {
  readonly name: string
  readonly subject: string
  readonly queue_group: string
  readonly num_requests: number
  readonly num_errors: number
  readonly last_error: string
  readonly processing_time: number
  readonly average_processing_time: number
  readonly metadata?: Readonly<Record<string, string>>
}

export interface ServicePingResponse {
  readonly type: 'io.nats.micro.v1.ping_response'
  readonly name: string
  readonly id: string
  readonly version: string
  readonly metadata?: Readonly<Record<string, string>>
}

export interface ServiceInfoResponse {
  readonly type: 'io.nats.micro.v1.info_response'
  readonly name: string
  readonly id: string
  readonly version: string
  readonly description: string
  readonly metadata?: Readonly<Record<string, string>>
  readonly endpoints: readonly EndpointInfo[]
}

export interface ServiceStatsResponse {
  readonly type: 'io.nats.micro.v1.stats_response'
  readonly name: string
  readonly id: string
  readonly version: string
  readonly started: string
  readonly metadata?: Readonly<Record<string, string>>
  readonly endpoints: readonly EndpointStats[]
}

interface InternalEndpoint {
  readonly name: string
  readonly subject: string
  readonly queueGroup: string
  readonly metadata: Readonly<Record<string, string>> | undefined
  readonly sub: CallbackSubscription
  numRequests: number
  numErrors: number
  lastError: string
  processingTimeNs: number
}

function sanitizeHeaderValue(value: string): string {
  let needsSanitize = false
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i)
    if (c === 13 || c === 10) {
      needsSanitize = true
      break
    }
  }
  if (!needsSanitize) return value
  let out = ''
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i)
    if (c === 13 || c === 10) {
      out += ' '
    } else {
      out += value.charAt(i)
    }
  }
  return out
}

export class ServiceGroup {
  private readonly service: Service
  private readonly prefix: string
  private readonly defaultQueueGroup: string

  constructor(service: Service, prefix: string, defaultQueueGroup: string) {
    this.service = service
    this.prefix = prefix
    this.defaultQueueGroup = defaultQueueGroup
  }

  addGroup(subPrefix: string, queueGroup?: string): ServiceGroup {
    const combined =
      this.prefix.length > 0 && subPrefix.length > 0
        ? `${this.prefix}.${subPrefix}`
        : subPrefix.length > 0
          ? subPrefix
          : this.prefix
    return new ServiceGroup(this.service, combined, queueGroup ?? this.defaultQueueGroup)
  }

  addEndpoint(name: string, handler: ServiceHandler, opts: EndpointOptions = {}): void {
    const rawSubj = opts.subject ?? name
    const subject = this.prefix.length > 0 ? `${this.prefix}.${rawSubj}` : rawSubj
    const queueGroup = opts.queueGroup !== undefined ? opts.queueGroup : this.defaultQueueGroup
    this.service.registerEndpoint(name, subject, queueGroup, handler, opts.metadata)
  }
}

export class Service {
  readonly name: string
  readonly id: string
  readonly version: string
  readonly description: string
  readonly started: string
  private readonly nc: NatsConnection
  private readonly metadata: Readonly<Record<string, string>> | undefined
  private readonly defaultQueueGroup: string
  private readonly endpoints: InternalEndpoint[]
  private readonly controlSubs: CallbackSubscription[]
  private stopped: boolean

  constructor(nc: NatsConnection, config: ServiceConfig) {
    validateServiceName(config.name)
    validateSemver(config.version)
    // Preserve explicit '' opt-out; default to 'q' only when undefined
    const queueGroup = config.queueGroup === undefined ? 'q' : config.queueGroup
    if (queueGroup.length > 0) {
      validateQueueGroup(queueGroup)
    }

    this.nc = nc
    this.name = config.name
    this.id = nc.nextNuid()
    this.version = config.version
    this.description = config.description ?? ''
    this.started = new Date().toISOString()
    this.metadata = config.metadata
    this.defaultQueueGroup = queueGroup
    this.endpoints = []
    this.controlSubs = []
    this.stopped = false

    this.registerControlResponders()
  }

  private registerControlResponders(): void {
    const pingSubjects = [
      '$SRV.PING',
      `$SRV.PING.${this.name}`,
      `$SRV.PING.${this.name}.${this.id}`,
    ]
    const infoSubjects = [
      '$SRV.INFO',
      `$SRV.INFO.${this.name}`,
      `$SRV.INFO.${this.name}.${this.id}`,
    ]
    const statsSubjects = [
      '$SRV.STATS',
      `$SRV.STATS.${this.name}`,
      `$SRV.STATS.${this.name}.${this.id}`,
    ]

    for (let i = 0; i < pingSubjects.length; i++) {
      const s = pingSubjects[i]
      if (s !== undefined) {
        this.controlSubs.push(
          this.nc.subscribeCallback(s, (msg) => {
            msg.respond(JSON.stringify(this.ping()))
          }),
        )
      }
    }
    for (let i = 0; i < infoSubjects.length; i++) {
      const s = infoSubjects[i]
      if (s !== undefined) {
        this.controlSubs.push(
          this.nc.subscribeCallback(s, (msg) => {
            msg.respond(JSON.stringify(this.info()))
          }),
        )
      }
    }
    for (let i = 0; i < statsSubjects.length; i++) {
      const s = statsSubjects[i]
      if (s !== undefined) {
        this.controlSubs.push(
          this.nc.subscribeCallback(s, (msg) => {
            msg.respond(JSON.stringify(this.stats()))
          }),
        )
      }
    }
  }

  addGroup(prefix: string, queueGroup?: string): ServiceGroup {
    return new ServiceGroup(
      this,
      prefix,
      queueGroup !== undefined ? queueGroup : this.defaultQueueGroup,
    )
  }

  addEndpoint(name: string, handler: ServiceHandler, opts: EndpointOptions = {}): void {
    const subject = opts.subject ?? name
    const queueGroup = opts.queueGroup !== undefined ? opts.queueGroup : this.defaultQueueGroup
    this.registerEndpoint(name, subject, queueGroup, handler, opts.metadata)
  }

  registerEndpoint(
    name: string,
    subject: string,
    queueGroup: string,
    handler: ServiceHandler,
    metadata?: Readonly<Record<string, string>>,
  ): void {
    validateSubscribeSubject(subject)
    if (queueGroup.length > 0) {
      validateQueueGroup(queueGroup)
    }

    const record: InternalEndpoint = {
      name,
      subject,
      queueGroup,
      metadata,
      sub: this.nc.subscribeCallback(
        subject,
        async (msg) => {
          const t0 = performance.now()
          record.numRequests++
          try {
            await handler(msg)
          } catch (err) {
            record.numErrors++
            const errMsg = err instanceof Error ? err.message : String(err)
            record.lastError = errMsg
            const hdrs = new MsgHeaders()
            hdrs.set('Nats-Service-Error', sanitizeHeaderValue(errMsg))
            hdrs.set('Nats-Service-Error-Code', '500')
            msg.respond(new Uint8Array(0), { headers: hdrs })
          } finally {
            const elapsedNs = Math.max(0, Math.round((performance.now() - t0) * 1_000_000))
            record.processingTimeNs += elapsedNs
          }
        },
        queueGroup.length > 0 ? { queue: queueGroup } : {},
      ),
      numRequests: 0,
      numErrors: 0,
      lastError: '',
      processingTimeNs: 0,
    }
    this.endpoints.push(record)
  }

  ping(): ServicePingResponse {
    return {
      type: 'io.nats.micro.v1.ping_response',
      name: this.name,
      id: this.id,
      version: this.version,
      metadata: this.metadata,
    }
  }

  info(): ServiceInfoResponse {
    return {
      type: 'io.nats.micro.v1.info_response',
      name: this.name,
      id: this.id,
      version: this.version,
      description: this.description,
      metadata: this.metadata,
      endpoints: this.endpoints.map((ep) => ({
        name: ep.name,
        subject: ep.subject,
        queue_group: ep.queueGroup,
        metadata: ep.metadata,
      })),
    }
  }

  stats(): ServiceStatsResponse {
    return {
      type: 'io.nats.micro.v1.stats_response',
      name: this.name,
      id: this.id,
      version: this.version,
      started: this.started,
      metadata: this.metadata,
      endpoints: this.endpoints.map((ep) => ({
        name: ep.name,
        subject: ep.subject,
        queue_group: ep.queueGroup,
        num_requests: ep.numRequests,
        num_errors: ep.numErrors,
        last_error: ep.lastError,
        processing_time: ep.processingTimeNs,
        average_processing_time:
          ep.numRequests > 0 ? Math.round(ep.processingTimeNs / ep.numRequests) : 0,
        metadata: ep.metadata,
      })),
    }
  }

  reset(): void {
    for (let i = 0; i < this.endpoints.length; i++) {
      const ep = this.endpoints[i]
      if (ep !== undefined) {
        ep.numRequests = 0
        ep.numErrors = 0
        ep.lastError = ''
        ep.processingTimeNs = 0
      }
    }
  }

  async stop(): Promise<void> {
    if (this.stopped) return
    this.stopped = true
    const drains: Promise<void>[] = []
    for (let i = 0; i < this.endpoints.length; i++) {
      const ep = this.endpoints[i]
      if (ep !== undefined) drains.push(ep.sub.drain())
    }
    for (let i = 0; i < this.controlSubs.length; i++) {
      const sub = this.controlSubs[i]
      if (sub !== undefined) drains.push(sub.drain())
    }
    await Promise.all(drains)
  }

  [Symbol.asyncDispose](): Promise<void> {
    return this.stop()
  }
}

export function addService(nc: NatsConnection, config: ServiceConfig): Service {
  return new Service(nc, config)
}
