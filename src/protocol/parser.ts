import { U8x16 } from '#simd'
import { ERR_MAX_PAYLOAD, ERR_PROTOCOL_OP, NatsProtocolError } from '../errors.ts'
import { decodeHeaders, type MsgHeaders, type Utf8Decoder } from './headers.ts'

const MAX_CONTROL_LINE = 65_536
const DEFAULT_MAX_PAYLOAD = 1_048_576 + 65_536
const SHRINK_THRESHOLD = 65_536
const COMPACT_TAIL_THRESHOLD = 16_384
const INITIAL_BUF_SIZE = 16_384
const PAYLOAD_SLAB_SIZE = 16_384
const PAYLOAD_SLAB_MAX_ITEM = 4_096
const SUBJECT_CACHE_MAX_LEN = 256

const CR = 13
const LF = 10
const SPACE = 32
const TAB = 9

// Parser states
const STATE_OP_LINE = 0
const STATE_PAYLOAD = 1
const STATE_TRAILING_CRLF = 2

export interface NatsParserHandlers {
  onInfo(jsonText: string): void
  onMsg(
    subject: string,
    sid: number,
    reply: string | undefined,
    data: Uint8Array,
    headers: MsgHeaders | undefined,
  ): void
  onPing(): void
  onPong(): void
  onOk(): void
  onErr(message: string): void
}

function isWs(b: number): boolean {
  return b === SPACE || b === TAB
}

function decodeAscii(buf: Uint8Array, start: number, end: number): string {
  let out = ''
  for (let i = start; i < end; i++) {
    out += String.fromCharCode(buf[i] ?? 0)
  }
  return out
}

function parseNonNegInt(buf: Uint8Array, start: number, end: number): number {
  if (start >= end) return -1
  let val = 0
  for (let i = start; i < end; i++) {
    const b = buf[i] ?? 0
    if (b < 48 || b > 57) return -1
    val = val * 10 + (b - 48)
    if (val > 2_147_483_647) return -1
  }
  return val
}

function matchPrefixUpper(buf: Uint8Array, start: number, end: number, expected: string): boolean {
  if (end - start < expected.length) return false
  for (let i = 0; i < expected.length; i++) {
    let b = buf[start + i] ?? 0
    if (b >= 97 && b <= 122) b -= 32
    if (b !== expected.charCodeAt(i)) return false
  }
  return true
}

export class NatsParser {
  private readonly handlers: NatsParserHandlers
  private readonly decoder: Utf8Decoder
  private buf: Uint8Array
  private readPos: number
  private writePos: number
  private state: number
  private maxPayloadCap: number

  // Pending MSG / HMSG metadata while waiting for payload bytes
  private pendingSubject: string
  private pendingSid: number
  private pendingReply: string | undefined
  private pendingHdrLen: number
  private pendingTotalLen: number
  private pendingHasHeaders: boolean
  private resetGeneration: number

  // Pooled receive copy slab and 1-slot MRU subject cache
  private slab: Uint8Array
  private slabOffset: number
  private readonly emptyBytes: Uint8Array
  private readonly lastSubjectBuf: Uint8Array
  private lastSubjectLen: number
  private lastSubjectStr: string

  constructor(handlers: NatsParserHandlers, initialBufSize = INITIAL_BUF_SIZE) {
    this.handlers = handlers
    this.decoder = new TextDecoder('utf-8', { fatal: false, ignoreBOM: false })
    this.buf = new Uint8Array(initialBufSize)
    this.readPos = 0
    this.writePos = 0
    this.state = STATE_OP_LINE
    this.maxPayloadCap = DEFAULT_MAX_PAYLOAD
    this.pendingSubject = ''
    this.pendingSid = 0
    this.pendingReply = undefined
    this.pendingHdrLen = 0
    this.pendingTotalLen = 0
    this.pendingHasHeaders = false
    this.resetGeneration = 0
    this.slab = new Uint8Array(PAYLOAD_SLAB_SIZE)
    this.slabOffset = 0
    this.emptyBytes = new Uint8Array(0)
    this.lastSubjectBuf = new Uint8Array(SUBJECT_CACHE_MAX_LEN)
    this.lastSubjectLen = 0
    this.lastSubjectStr = ''
  }

  private copyPayload(start: number, end: number): Uint8Array {
    const len = end - start
    if (len === 0) return this.emptyBytes
    if (len <= PAYLOAD_SLAB_MAX_ITEM) {
      if (this.slabOffset + len > this.slab.length) {
        this.slab = new Uint8Array(PAYLOAD_SLAB_SIZE)
        this.slabOffset = 0
      }
      const outStart = this.slabOffset
      const outEnd = outStart + len
      this.slab.set(this.buf.subarray(start, end), outStart)
      this.slabOffset = outEnd
      return this.slab.subarray(outStart, outEnd)
    }
    return this.buf.slice(start, end)
  }

  private decodeSubject(start: number, end: number): string {
    const len = end - start
    if (len === this.lastSubjectLen && len > 0) {
      let same = true
      for (let i = 0; i < len; i++) {
        if (this.buf[start + i] !== this.lastSubjectBuf[i]) {
          same = false
          break
        }
      }
      if (same) return this.lastSubjectStr
    }
    const decoded = this.decoder.decode(this.buf.subarray(start, end))
    if (len > 0 && len <= SUBJECT_CACHE_MAX_LEN) {
      this.lastSubjectBuf.set(this.buf.subarray(start, end), 0)
      this.lastSubjectLen = len
      this.lastSubjectStr = decoded
    }
    return decoded
  }

  setMaxPayload(maxPayload: number): void {
    if (maxPayload > 0) {
      this.maxPayloadCap = maxPayload + 65_536
    }
  }

  reset(): void {
    this.resetGeneration++
    this.readPos = 0
    this.writePos = 0
    this.state = STATE_OP_LINE
    this.pendingSubject = ''
    this.pendingSid = 0
    this.pendingReply = undefined
    this.pendingHdrLen = 0
    this.pendingTotalLen = 0
    this.pendingHasHeaders = false
  }

  private appendChunk(chunk: Uint8Array): void {
    const needed = chunk.length
    if (needed === 0) return
    const unread = this.writePos - this.readPos
    if (this.buf.length - this.writePos < needed) {
      if (unread > 0 && this.buf.length - unread >= needed) {
        this.buf.copyWithin(0, this.readPos, this.writePos)
        this.readPos = 0
        this.writePos = unread
      } else {
        let nextCap = this.buf.length
        while (nextCap - unread < needed) {
          nextCap *= 2
        }
        const grown = new Uint8Array(nextCap)
        if (unread > 0) {
          grown.set(this.buf.subarray(this.readPos, this.writePos), 0)
        }
        this.buf = grown
        this.readPos = 0
        this.writePos = unread
      }
    }
    this.buf.set(chunk, this.writePos)
    this.writePos += needed
  }

  private maybeCompact(): void {
    const unread = this.writePos - this.readPos
    if (unread === 0) {
      this.readPos = 0
      this.writePos = 0
      if (this.buf.length > SHRINK_THRESHOLD) {
        this.buf = new Uint8Array(INITIAL_BUF_SIZE)
      }
      return
    }
    if (this.buf.length > SHRINK_THRESHOLD && unread <= COMPACT_TAIL_THRESHOLD) {
      const next = new Uint8Array(INITIAL_BUF_SIZE)
      next.set(this.buf.subarray(this.readPos, this.writePos), 0)
      this.buf = next
      this.readPos = 0
      this.writePos = unread
    }
  }

  private findCrLfInUnread(): number {
    let pos = this.readPos
    const limit = this.writePos - 1
    while (pos < limit) {
      const cr = pos >= this.buf.length ? -1 : U8x16.findByte(this.buf, pos, CR)
      if (cr === -1 || cr >= limit) return -1
      if (this.buf[cr + 1] === LF) return cr
      pos = cr + 1
    }
    return -1
  }

  feed(chunk: Uint8Array): void {
    const gen = this.resetGeneration
    this.appendChunk(chunk)

    while (this.readPos < this.writePos) {
      if (this.resetGeneration !== gen) return
      if (this.state === STATE_OP_LINE) {
        const cr = this.findCrLfInUnread()
        if (cr === -1) {
          if (this.writePos - this.readPos > MAX_CONTROL_LINE) {
            throw new NatsProtocolError(
              ERR_PROTOCOL_OP,
              `Control line exceeds maximum length of ${MAX_CONTROL_LINE} bytes`,
              true,
            )
          }
          break
        }
        const lineStart = this.readPos
        const lineLen = cr - lineStart
        if (lineLen > MAX_CONTROL_LINE) {
          throw new NatsProtocolError(
            ERR_PROTOCOL_OP,
            `Control line exceeds maximum length of ${MAX_CONTROL_LINE} bytes`,
            true,
          )
        }
        this.readPos = cr + 2
        this.parseOpLine(lineStart, cr)
        if (this.resetGeneration !== gen) return
      } else if (this.state === STATE_PAYLOAD) {
        const avail = this.writePos - this.readPos
        if (avail < this.pendingTotalLen) {
          break
        }
        const payloadStart = this.readPos
        const payloadEnd = payloadStart + this.pendingTotalLen
        this.readPos = payloadEnd
        this.state = STATE_TRAILING_CRLF

        // Wait for trailing \r\n BEFORE dispatching so framing errors are caught first
        if (this.writePos - this.readPos < 2) {
          // Rewind readPos so STATE_TRAILING_CRLF is validated once the 2 bytes arrive,
          // and deliver only after verifying trailing CRLF!
          this.readPos = payloadStart
          this.state = STATE_PAYLOAD
          if (avail < this.pendingTotalLen + 2) {
            break
          }
        }
        if (this.buf[payloadEnd] !== CR || this.buf[payloadEnd + 1] !== LF) {
          throw new NatsProtocolError(
            ERR_PROTOCOL_OP,
            'Missing trailing CRLF after message payload',
            true,
          )
        }
        this.readPos = payloadEnd + 2
        this.state = STATE_OP_LINE

        let hdrs: MsgHeaders | undefined
        let bodyStart = payloadStart
        if (this.pendingHasHeaders) {
          hdrs = decodeHeaders(this.buf, payloadStart, payloadStart + this.pendingHdrLen, this.decoder)
          bodyStart = payloadStart + this.pendingHdrLen
        }
        const bodyLen = payloadEnd - bodyStart
        const data = this.copyPayload(bodyStart, payloadEnd)

        const subject = this.pendingSubject
        const sid = this.pendingSid
        const reply = this.pendingReply
        this.pendingSubject = ''
        this.pendingReply = undefined

        this.handlers.onMsg(subject, sid, reply, data, hdrs)
        if (this.resetGeneration !== gen) return
      } else {
        // STATE_TRAILING_CRLF fallback (should not be reached since payload checks +2)
        if (this.writePos - this.readPos < 2) break
        if (this.buf[this.readPos] !== CR || this.buf[this.readPos + 1] !== LF) {
          throw new NatsProtocolError(
            ERR_PROTOCOL_OP,
            'Missing trailing CRLF after message payload',
            true,
          )
        }
        this.readPos += 2
        this.state = STATE_OP_LINE
      }
    }

    if (this.resetGeneration !== gen) return
    this.maybeCompact()
  }

  private parseOpLine(start: number, end: number): void {
    const len = end - start
    if (len === 0) {
      throw new NatsProtocolError(ERR_PROTOCOL_OP, 'Empty protocol control line', true)
    }

    const b0 = this.buf[start] ?? 0
    const u0 = b0 >= 97 && b0 <= 122 ? b0 - 32 : b0

    // Fast dispatch on first byte
    if (u0 === 77 && matchPrefixUpper(this.buf, start, end, 'MSG') && len > 3 && isWs(this.buf[start + 3] ?? 0)) {
      this.parseMsgOp(start + 4, end, false)
      return
    }
    if (u0 === 72 && matchPrefixUpper(this.buf, start, end, 'HMSG') && len > 4 && isWs(this.buf[start + 4] ?? 0)) {
      this.parseMsgOp(start + 5, end, true)
      return
    }
    if (u0 === 80) {
      if (len === 4 && matchPrefixUpper(this.buf, start, end, 'PING')) {
        this.handlers.onPing()
        return
      }
      if (len === 4 && matchPrefixUpper(this.buf, start, end, 'PONG')) {
        this.handlers.onPong()
        return
      }
    }
    if (u0 === 43 && len === 3 && matchPrefixUpper(this.buf, start, end, '+OK')) {
      this.handlers.onOk()
      return
    }
    if (u0 === 73 && matchPrefixUpper(this.buf, start, end, 'INFO') && len > 4 && isWs(this.buf[start + 4] ?? 0)) {
      let jsonStart = start + 5
      while (jsonStart < end && isWs(this.buf[jsonStart] ?? 0)) jsonStart++
      const jsonText = this.decoder.decode(this.buf.subarray(jsonStart, end))
      this.handlers.onInfo(jsonText)
      return
    }
    if (u0 === 45 && matchPrefixUpper(this.buf, start, end, '-ERR')) {
      let msgStart = start + 4
      while (msgStart < end && isWs(this.buf[msgStart] ?? 0)) msgStart++
      let msgEnd = end
      if (msgEnd - msgStart >= 2 && this.buf[msgStart] === 39 && this.buf[msgEnd - 1] === 39) {
        msgStart++
        msgEnd--
      }
      const errMsg = this.decoder.decode(this.buf.subarray(msgStart, msgEnd))
      this.handlers.onErr(errMsg)
      return
    }

    throw new NatsProtocolError(
      ERR_PROTOCOL_OP,
      `Unknown protocol operation: "${decodeAscii(this.buf, start, Math.min(end, start + 32))}"`,
      true,
    )
  }

  private parseMsgOp(start: number, end: number, hasHeaders: boolean): void {
    // Tokenize up to 5 tokens in-place without allocating arrays
    let pos = start
    let t0s = 0
    let t0e = 0
    let t1s = 0
    let t1e = 0
    let t2s = 0
    let t2e = 0
    let t3s = 0
    let t3e = 0
    let t4s = 0
    let t4e = 0
    let count = 0

    while (pos < end) {
      while (pos < end && isWs(this.buf[pos] ?? 0)) pos++
      if (pos >= end) break
      const ts = pos
      while (pos < end && !isWs(this.buf[pos] ?? 0)) pos++
      const te = pos
      if (count === 0) {
        t0s = ts
        t0e = te
      } else if (count === 1) {
        t1s = ts
        t1e = te
      } else if (count === 2) {
        t2s = ts
        t2e = te
      } else if (count === 3) {
        t3s = ts
        t3e = te
      } else if (count === 4) {
        t4s = ts
        t4e = te
      } else {
        throw new NatsProtocolError(ERR_PROTOCOL_OP, 'Too many tokens in MSG/HMSG line', true)
      }
      count++
    }

    if (!hasHeaders) {
      // MSG <subject> <sid> [reply-to] <#bytes>
      if (count !== 3 && count !== 4) {
        throw new NatsProtocolError(ERR_PROTOCOL_OP, 'Malformed MSG control line', true)
      }
      const sid = parseNonNegInt(this.buf, t1s, t1e)
      const totalLen = count === 3 ? parseNonNegInt(this.buf, t2s, t2e) : parseNonNegInt(this.buf, t3s, t3e)
      if (sid < 0 || totalLen < 0) {
        throw new NatsProtocolError(ERR_PROTOCOL_OP, 'Invalid sid or byte length in MSG line', true)
      }
      if (totalLen > this.maxPayloadCap) {
        throw new NatsProtocolError(
          ERR_MAX_PAYLOAD,
          `Message payload (${totalLen}) exceeds max payload cap (${this.maxPayloadCap})`,
          true,
        )
      }
      this.pendingSubject = this.decodeSubject(t0s, t0e)
      this.pendingSid = sid
      this.pendingReply = count === 4 ? this.decoder.decode(this.buf.subarray(t2s, t2e)) : undefined
      this.pendingHdrLen = 0
      this.pendingTotalLen = totalLen
      this.pendingHasHeaders = false
      this.state = STATE_PAYLOAD
      return
    }

    // HMSG <subject> <sid> [reply-to] <#hdr-bytes> <#total-bytes>
    if (count !== 4 && count !== 5) {
      throw new NatsProtocolError(ERR_PROTOCOL_OP, 'Malformed HMSG control line', true)
    }
    const sid = parseNonNegInt(this.buf, t1s, t1e)
    const hdrLen = count === 4 ? parseNonNegInt(this.buf, t2s, t2e) : parseNonNegInt(this.buf, t3s, t3e)
    const totalLen = count === 4 ? parseNonNegInt(this.buf, t3s, t3e) : parseNonNegInt(this.buf, t4s, t4e)
    if (sid < 0 || hdrLen < 0 || totalLen < 0 || hdrLen > totalLen) {
      throw new NatsProtocolError(ERR_PROTOCOL_OP, 'Invalid header/total length in HMSG line', true)
    }
    if (totalLen > this.maxPayloadCap) {
      throw new NatsProtocolError(
        ERR_MAX_PAYLOAD,
        `HMSG payload (${totalLen}) exceeds max payload cap (${this.maxPayloadCap})`,
        true,
      )
    }
    this.pendingSubject = this.decodeSubject(t0s, t0e)
    this.pendingSid = sid
    this.pendingReply = count === 5 ? this.decoder.decode(this.buf.subarray(t2s, t2e)) : undefined
    this.pendingHdrLen = hdrLen
    this.pendingTotalLen = totalLen
    this.pendingHasHeaders = true
    this.state = STATE_PAYLOAD
  }
}
