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

  private writeAsciiAt(offset: number, text: string): number {
    const len = text.length
    this.ensureScratch(offset + len, offset)
    for (let i = 0; i < len; i++) {
      this.scratch[offset + i] = text.charCodeAt(i) & 0x7f
    }
    return offset + len
  }

  private writeNonNegIntAt(offset: number, n: number): number {
    this.ensureScratch(offset + 12, offset)
    if (n === 0) {
      this.scratch[offset] = 48
      return offset + 1
    }
    let val = n
    let digits = 0
    while (val > 0) {
      digits++
      val = Math.floor(val / 10)
    }
    let pos = offset + digits
    val = n
    while (val > 0) {
      pos--
      this.scratch[pos] = 48 + (val % 10)
      val = Math.floor(val / 10)
    }
    return offset + digits
  }

  encodePubView(subject: string, payload: Uint8Array, reply?: string): Uint8Array {
    // PUB <subject> [reply] <len>\r\n<payload>\r\n
    const estHeader = 8 + subject.length + (reply !== undefined ? reply.length + 1 : 0) + 12
    this.ensureScratch(estHeader + payload.length + 2, 0)
    let pos = 0
    this.scratch[pos++] = 80 // 'P'
    this.scratch[pos++] = 85 // 'U'
    this.scratch[pos++] = 66 // 'B'
    this.scratch[pos++] = 32 // ' '
    pos = this.writeAsciiAt(pos, subject)
    this.scratch[pos++] = 32
    if (reply !== undefined && reply.length > 0) {
      pos = this.writeAsciiAt(pos, reply)
      this.scratch[pos++] = 32
    }
    pos = this.writeNonNegIntAt(pos, payload.length)
    this.scratch[pos++] = CR
    this.scratch[pos++] = LF
    const total = pos + payload.length + 2
    this.ensureScratch(total, pos)
    if (payload.length > 0) {
      this.scratch.set(payload, pos)
    }
    this.scratch[pos + payload.length] = CR
    this.scratch[pos + payload.length + 1] = LF
    return this.scratch.subarray(0, total)
  }

  encodePub(subject: string, payload: Uint8Array, reply?: string): Uint8Array {
    return this.encodePubView(subject, payload, reply).slice()
  }

  encodeHpubView(
    subject: string,
    hdrs: MsgHeaders,
    payload: Uint8Array,
    reply?: string,
  ): { readonly frame: Uint8Array; readonly wirePayloadBytes: number } {
    const hdrBytes = hdrs.encode(this.textEncoder)
    const totalLen = hdrBytes.length + payload.length
    const estHeader = 9 + subject.length + (reply !== undefined ? reply.length + 1 : 0) + 24
    this.ensureScratch(estHeader + totalLen + 2, 0)
    let pos = 0
    this.scratch[pos++] = 72 // 'H'
    this.scratch[pos++] = 80 // 'P'
    this.scratch[pos++] = 85 // 'U'
    this.scratch[pos++] = 66 // 'B'
    this.scratch[pos++] = 32 // ' '
    pos = this.writeAsciiAt(pos, subject)
    this.scratch[pos++] = 32
    if (reply !== undefined && reply.length > 0) {
      pos = this.writeAsciiAt(pos, reply)
      this.scratch[pos++] = 32
    }
    pos = this.writeNonNegIntAt(pos, hdrBytes.length)
    this.scratch[pos++] = 32
    pos = this.writeNonNegIntAt(pos, totalLen)
    this.scratch[pos++] = CR
    this.scratch[pos++] = LF
    const total = pos + totalLen + 2
    this.ensureScratch(total, pos)
    this.scratch.set(hdrBytes, pos)
    if (payload.length > 0) {
      this.scratch.set(payload, pos + hdrBytes.length)
    }
    this.scratch[pos + totalLen] = CR
    this.scratch[pos + totalLen + 1] = LF
    return {
      frame: this.scratch.subarray(0, total),
      wirePayloadBytes: totalLen,
    }
  }

  encodeHpub(
    subject: string,
    hdrs: MsgHeaders,
    payload: Uint8Array,
    reply?: string,
  ): { readonly frame: Uint8Array; readonly wirePayloadBytes: number } {
    const view = this.encodeHpubView(subject, hdrs, payload, reply)
    return {
      frame: view.frame.slice(),
      wirePayloadBytes: view.wirePayloadBytes,
    }
  }
}
