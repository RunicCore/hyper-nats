import type { NatsConnection } from '../connection/connection.ts'
import type { NatsMsg } from '../connection/subscription.ts'
import { ERR_INVALID_SYNTAX, NatsProtocolError } from '../errors.ts'
import type { MsgHeaders } from '../protocol/headers.ts'

export interface JsMsgInfo {
  readonly domain: string | undefined
  readonly accountHash: string | undefined
  readonly stream: string
  readonly consumer: string
  readonly delivered: number
  readonly streamSeq: number
  readonly consumerSeq: number
  readonly timestampNanos: bigint
  readonly timestampMs: number
  readonly pending: number
}

function parseNonNegIntStr(s: string, field: string): number {
  if (s.length === 0) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, `Empty ${field} in $JS.ACK reply`, false)
  }
  let val = 0
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i)
    if (c < 48 || c > 57) {
      throw new NatsProtocolError(
        ERR_INVALID_SYNTAX,
        `Invalid ${field} "${s}" in $JS.ACK reply`,
        false,
      )
    }
    val = val * 10 + (c - 48)
  }
  return val
}

function parseNonNegBigIntStr(s: string, field: string): bigint {
  if (s.length === 0) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, `Empty ${field} in $JS.ACK reply`, false)
  }
  for (let i = 0; i < s.length; i++) {
    const c = s.charCodeAt(i)
    if (c < 48 || c > 57) {
      throw new NatsProtocolError(
        ERR_INVALID_SYNTAX,
        `Invalid ${field} "${s}" in $JS.ACK reply`,
        false,
      )
    }
  }
  return BigInt(s)
}

export function parseJsAckReply(reply: string): JsMsgInfo {
  const parts = reply.split('.')
  if (parts[0] !== '$JS' || parts[1] !== 'ACK') {
    throw new NatsProtocolError(
      ERR_INVALID_SYNTAX,
      `Invalid JetStream ACK subject prefix: "${reply}"`,
      false,
    )
  }

  if (parts.length === 9) {
    const stream = parts[2] ?? ''
    const consumer = parts[3] ?? ''
    const delivered = parseNonNegIntStr(parts[4] ?? '', 'delivered')
    const streamSeq = parseNonNegIntStr(parts[5] ?? '', 'streamSeq')
    const consumerSeq = parseNonNegIntStr(parts[6] ?? '', 'consumerSeq')
    const timestampNanos = parseNonNegBigIntStr(parts[7] ?? '', 'timestamp')
    const pending = parseNonNegIntStr(parts[8] ?? '', 'pending')
    return {
      domain: undefined,
      accountHash: undefined,
      stream,
      consumer,
      delivered,
      streamSeq,
      consumerSeq,
      timestampNanos,
      timestampMs: Number(timestampNanos / 1_000_000n),
      pending,
    }
  }

  if (parts.length === 11) {
    const rawDomain = parts[2] ?? ''
    const domain = rawDomain === '_' || rawDomain.length === 0 ? undefined : rawDomain
    const rawAccHash = parts[3] ?? ''
    const accountHash = rawAccHash === '_' || rawAccHash.length === 0 ? undefined : rawAccHash
    const stream = parts[4] ?? ''
    const consumer = parts[5] ?? ''
    const delivered = parseNonNegIntStr(parts[6] ?? '', 'delivered')
    const streamSeq = parseNonNegIntStr(parts[7] ?? '', 'streamSeq')
    const consumerSeq = parseNonNegIntStr(parts[8] ?? '', 'consumerSeq')
    const timestampNanos = parseNonNegBigIntStr(parts[9] ?? '', 'timestamp')
    const pending = parseNonNegIntStr(parts[10] ?? '', 'pending')
    return {
      domain,
      accountHash,
      stream,
      consumer,
      delivered,
      streamSeq,
      consumerSeq,
      timestampNanos,
      timestampMs: Number(timestampNanos / 1_000_000n),
      pending,
    }
  }

  throw new NatsProtocolError(
    ERR_INVALID_SYNTAX,
    `Expected 9 or 11 tokens in $JS.ACK reply, got ${parts.length}: "${reply}"`,
    false,
  )
}

export class JsMsg {
  readonly subject: string
  readonly data: Uint8Array
  readonly headers: MsgHeaders | undefined
  readonly info: JsMsgInfo
  readonly seq: number
  private readonly msg: NatsMsg
  private readonly nc: NatsConnection
  private acked: boolean

  constructor(msg: NatsMsg, nc: NatsConnection, info?: JsMsgInfo) {
    this.msg = msg
    this.nc = nc
    this.subject = msg.subject
    this.data = msg.data
    this.headers = msg.headers
    if (info !== undefined) {
      this.info = info
    } else if (msg.reply !== undefined) {
      this.info = parseJsAckReply(msg.reply)
    } else {
      throw new NatsProtocolError(ERR_INVALID_SYNTAX, 'JetStream message missing ACK reply subject', false)
    }
    this.seq = this.info.streamSeq
    this.acked = false
  }

  get didAck(): boolean {
    return this.acked
  }

  string(): string {
    return this.msg.string()
  }

  json(): unknown {
    return this.msg.json()
  }

  ack(): void {
    if (this.acked || this.msg.reply === undefined) return
    this.acked = true
    this.nc.publish(this.msg.reply, '+ACK')
  }

  async ackSync(timeoutMs = 5_000): Promise<void> {
    if (this.acked || this.msg.reply === undefined) return
    this.acked = true
    try {
      await this.nc.request(this.msg.reply, '+ACK', { timeoutMs })
    } catch (err) {
      this.acked = false
      throw err
    }
  }

  nak(delayMs?: number): void {
    if (this.acked || this.msg.reply === undefined) return
    this.acked = true
    if (delayMs !== undefined && delayMs > 0) {
      const delayNs = Math.floor(delayMs * 1_000_000)
      this.nc.publish(this.msg.reply, `-NAK {"delay":${delayNs}}`)
    } else {
      this.nc.publish(this.msg.reply, '-NAK')
    }
  }

  working(): void {
    if (this.acked || this.msg.reply === undefined) return
    this.nc.publish(this.msg.reply, '+WPI')
  }

  term(reason?: string): void {
    if (this.acked || this.msg.reply === undefined) return
    this.acked = true
    if (reason !== undefined && reason.length > 0) {
      this.nc.publish(this.msg.reply, `+TERM ${reason}`)
    } else {
      this.nc.publish(this.msg.reply, '+TERM')
    }
  }
}
