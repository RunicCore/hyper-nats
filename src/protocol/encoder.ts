import type { MsgHeaders } from './headers.ts'

const INITIAL_SCRATCH_BYTES = 4096
const CR = 13
const LF = 10

export interface ConnectPayload {
  readonly verbose: boolean
  readonly pedantic: boolean
  readonly tls_required: boolean
  readonly auth_token?: string
  readonly user?: string
  readonly pass?: string
  readonly name?: string
  readonly lang: string
  readonly version: string
  readonly protocol: number
  readonly echo?: boolean
  readonly sig?: string
  readonly jwt?: string
  readonly nkey?: string
  readonly no_responders: boolean
  readonly headers: boolean
}

export class WireEncoder {
  private readonly textEncoder: InstanceType<typeof TextEncoder>
  private scratch: Uint8Array

  constructor(initialCapacity = INITIAL_SCRATCH_BYTES) {
    this.textEncoder = new TextEncoder()
    this.scratch = new Uint8Array(initialCapacity)
  }

  private ensureScratch(minBytes: number, preserveBytes = 0): void {
    if (this.scratch.length >= minBytes) return
    let next = this.scratch.length
    while (next < minBytes) {
      next *= 2
    }
    const grown = new Uint8Array(next)
    if (preserveBytes > 0) {
      grown.set(this.scratch.subarray(0, preserveBytes))
    }
    this.scratch = grown
  }

  private writeUtf8At(offset: number, text: string): number {
    // Worst-case UTF-8 expansion is 3 bytes per UTF-16 code unit
    const worstCase = text.length * 3
    this.ensureScratch(offset + worstCase, offset)
    const res = this.textEncoder.encodeInto(text, this.scratch.subarray(offset))
    return offset + (res.written ?? 0)
  }

  encodeUtf8(text: string): Uint8Array {
    if (text.length === 0) return new Uint8Array(0)
    const end = this.writeUtf8At(0, text)
    return this.scratch.slice(0, end)
  }

  encodeConnect(payload: ConnectPayload): Uint8Array {
    const line = `CONNECT ${JSON.stringify(payload)}\r\n`
    const end = this.writeUtf8At(0, line)
    return this.scratch.slice(0, end)
  }

  encodePing(): Uint8Array {
    const out = new Uint8Array(6)
    // PING\r\n
    out[0] = 80
    out[1] = 73
    out[2] = 78
    out[3] = 71
    out[4] = CR
    out[5] = LF
    return out
  }

  encodePong(): Uint8Array {
    const out = new Uint8Array(6)
    // PONG\r\n
    out[0] = 80
    out[1] = 79
    out[2] = 78
    out[3] = 71
    out[4] = CR
    out[5] = LF
    return out
  }

  encodeSub(subject: string, sid: number, queue?: string): Uint8Array {
    const line =
      queue !== undefined && queue.length > 0
        ? `SUB ${subject} ${queue} ${sid}\r\n`
        : `SUB ${subject} ${sid}\r\n`
    const end = this.writeUtf8At(0, line)
    return this.scratch.slice(0, end)
  }

  encodeUnsub(sid: number, maxMsgs?: number): Uint8Array {
    const line = maxMsgs !== undefined ? `UNSUB ${sid} ${maxMsgs}\r\n` : `UNSUB ${sid}\r\n`
    const end = this.writeUtf8At(0, line)
    return this.scratch.slice(0, end)
  }

  encodePub(subject: string, payload: Uint8Array, reply?: string): Uint8Array {
    const ctrl =
      reply !== undefined && reply.length > 0
        ? `PUB ${subject} ${reply} ${payload.length}\r\n`
        : `PUB ${subject} ${payload.length}\r\n`
    const ctrlEnd = this.writeUtf8At(0, ctrl)
    const total = ctrlEnd + payload.length + 2
    this.ensureScratch(total, ctrlEnd)
    if (payload.length > 0) {
      this.scratch.set(payload, ctrlEnd)
    }
    this.scratch[ctrlEnd + payload.length] = CR
    this.scratch[ctrlEnd + payload.length + 1] = LF
    return this.scratch.slice(0, total)
  }

  encodeHpub(
    subject: string,
    hdrs: MsgHeaders,
    payload: Uint8Array,
    reply?: string,
  ): { readonly frame: Uint8Array; readonly wirePayloadBytes: number } {
    const hdrBytes = hdrs.encode(this.textEncoder)
    const totalLen = hdrBytes.length + payload.length
    const ctrl =
      reply !== undefined && reply.length > 0
        ? `HPUB ${subject} ${reply} ${hdrBytes.length} ${totalLen}\r\n`
        : `HPUB ${subject} ${hdrBytes.length} ${totalLen}\r\n`
    const ctrlEnd = this.writeUtf8At(0, ctrl)
    const total = ctrlEnd + totalLen + 2
    this.ensureScratch(total, ctrlEnd)
    this.scratch.set(hdrBytes, ctrlEnd)
    if (payload.length > 0) {
      this.scratch.set(payload, ctrlEnd + hdrBytes.length)
    }
    this.scratch[ctrlEnd + totalLen] = CR
    this.scratch[ctrlEnd + totalLen + 1] = LF
    return {
      frame: this.scratch.slice(0, total),
      wirePayloadBytes: totalLen,
    }
  }
}
