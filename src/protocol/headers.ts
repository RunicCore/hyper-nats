import { U8x16 } from '#simd'
import { ERR_INVALID_SYNTAX, NatsProtocolError } from '../errors.ts'
import {
  isValidHeaderKey,
  isValidHeaderValue,
  validateHeaderKey,
  validateHeaderValue,
} from './scanner.ts'

export type Utf8Decoder = InstanceType<typeof TextDecoder>

const CR = 13
const LF = 10
const COLON = 58
const SPACE = 32
const TAB = 9
const NATS_HEADER_PREFIX = 'NATS/1.0'

interface HeaderEntry {
  readonly canonical: string
  readonly values: string[]
}

function validateStatusAndDescription(
  status: number | undefined,
  description: string | undefined,
  fatal: boolean,
): void {
  if (status !== undefined) {
    if (!Number.isInteger(status) || status < 100 || status > 999) {
      throw new NatsProtocolError(
        ERR_INVALID_SYNTAX,
        `Invalid NATS/1.0 status code: ${String(status)} (expected integer 100..999)`,
        fatal,
      )
    }
  }
  if (description !== undefined && !isValidHeaderValue(description)) {
    throw new NatsProtocolError(
      ERR_INVALID_SYNTAX,
      'Invalid NATS/1.0 status description: contains CR or LF',
      fatal,
    )
  }
}

export class MsgHeaders {
  private readonly map: Map<string, HeaderEntry>
  status: number | undefined
  description: string | undefined

  constructor(status?: number, description?: string) {
    validateStatusAndDescription(status, description, false)
    this.map = new Map<string, HeaderEntry>()
    this.status = status
    this.description = description
  }

  get(key: string): string | undefined {
    const entry = this.map.get(key.toLowerCase())
    if (entry === undefined) return undefined
    return entry.values[0]
  }

  values(key: string): readonly string[] {
    const entry = this.map.get(key.toLowerCase())
    if (entry === undefined) return []
    return entry.values.slice()
  }

  has(key: string): boolean {
    return this.map.has(key.toLowerCase())
  }

  set(key: string, value: string): void {
    validateHeaderKey(key)
    validateHeaderValue(value)
    const lower = key.toLowerCase()
    this.map.set(lower, { canonical: key, values: [value] })
  }

  append(key: string, value: string): void {
    validateHeaderKey(key)
    validateHeaderValue(value)
    const lower = key.toLowerCase()
    const existing = this.map.get(lower)
    if (existing !== undefined) {
      existing.values.push(value)
    } else {
      this.map.set(lower, { canonical: key, values: [value] })
    }
  }

  delete(key: string): boolean {
    return this.map.delete(key.toLowerCase())
  }

  keys(): string[] {
    const out: string[] = []
    for (const entry of this.map.values()) {
      out.push(entry.canonical)
    }
    return out
  }

  entries(): Array<readonly [string, readonly string[]]> {
    const out: Array<readonly [string, readonly string[]]> = []
    for (const entry of this.map.values()) {
      out.push([entry.canonical, entry.values.slice()])
    }
    return out
  }

  get size(): number {
    return this.map.size
  }

  encodeToString(): string {
    validateStatusAndDescription(this.status, this.description, false)
    let out = NATS_HEADER_PREFIX
    if (this.status !== undefined) {
      out += ` ${this.status}`
      if (this.description !== undefined && this.description.length > 0) {
        out += ` ${this.description}`
      }
    }
    out += '\r\n'
    for (const entry of this.map.values()) {
      for (let i = 0; i < entry.values.length; i++) {
        const val = entry.values[i]
        if (val !== undefined) {
          out += `${entry.canonical}: ${val}\r\n`
        }
      }
    }
    out += '\r\n'
    return out
  }

  encode(encoder?: InstanceType<typeof TextEncoder>): Uint8Array {
    const enc = encoder ?? new TextEncoder()
    return enc.encode(this.encodeToString())
  }
}

export function headers(status?: number, description?: string): MsgHeaders {
  return new MsgHeaders(status, description)
}

function decodeAsciiRange(buf: Uint8Array, start: number, end: number): string {
  let out = ''
  for (let i = start; i < end; i++) {
    out += String.fromCharCode(buf[i] ?? 0)
  }
  return out
}

function findCrLf(buf: Uint8Array, start: number, end: number): number {
  let pos = start
  while (pos < end - 1) {
    const cr = pos >= buf.length ? -1 : U8x16.findByte(buf, pos, CR)
    if (cr === -1 || cr >= end - 1) return -1
    if (buf[cr + 1] === LF) return cr
    pos = cr + 1
  }
  return -1
}

export function decodeHeaders(
  buf: Uint8Array,
  start: number,
  end: number,
  decoder: Utf8Decoder,
): MsgHeaders {
  if (end - start < 12) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, 'Truncated NATS/1.0 header block', true)
  }

  const firstCr = findCrLf(buf, start, end)
  if (firstCr === -1) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, 'Missing CRLF in NATS/1.0 header status line', true)
  }

  // Verify "NATS/1.0" prefix in-place
  if (firstCr - start < 8) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, 'Invalid NATS/1.0 header prefix', true)
  }
  const prefix = decodeAsciiRange(buf, start, start + 8)
  if (prefix !== NATS_HEADER_PREFIX) {
    throw new NatsProtocolError(
      ERR_INVALID_SYNTAX,
      `Unexpected NATS header version prefix: "${prefix}"`,
      true,
    )
  }

  const hdrs = new MsgHeaders()

  // Optional status code and description on line 1
  let linePos = start + 8
  while (linePos < firstCr && (buf[linePos] === SPACE || buf[linePos] === TAB)) {
    linePos++
  }
  if (linePos < firstCr) {
    // Parse 3-digit status code
    let code = 0
    let digits = 0
    while (linePos < firstCr) {
      const b = buf[linePos] ?? 0
      if (b < 48 || b > 57) break
      code = code * 10 + (b - 48)
      digits++
      linePos++
    }
    if (digits !== 3 || code < 100 || code > 999) {
      throw new NatsProtocolError(ERR_INVALID_SYNTAX, 'Invalid NATS/1.0 status code', true)
    }
    hdrs.status = code
    while (linePos < firstCr && (buf[linePos] === SPACE || buf[linePos] === TAB)) {
      linePos++
    }
    if (linePos < firstCr) {
      const desc = decoder.decode(buf.subarray(linePos, firstCr))
      if (!isValidHeaderValue(desc)) {
        throw new NatsProtocolError(
          ERR_INVALID_SYNTAX,
          'Invalid NATS/1.0 status description on wire',
          true,
        )
      }
      hdrs.description = desc
    }
  }

  // Parse header lines until empty \r\n
  let pos = firstCr + 2
  while (pos < end) {
    const cr = findCrLf(buf, pos, end)
    if (cr === -1) {
      throw new NatsProtocolError(ERR_INVALID_SYNTAX, 'Unterminated NATS/1.0 header line', true)
    }
    if (cr === pos) {
      // Terminating blank line
      return hdrs
    }
    const colon = pos >= buf.length ? -1 : U8x16.findByte(buf, pos, COLON)
    if (colon === -1 || colon >= cr || colon === pos) {
      throw new NatsProtocolError(ERR_INVALID_SYNTAX, 'Malformed NATS/1.0 header line (missing colon)', true)
    }
    const key = decodeAsciiRange(buf, pos, colon)
    if (!isValidHeaderKey(key)) {
      throw new NatsProtocolError(ERR_INVALID_SYNTAX, `Invalid NATS/1.0 header key on wire: "${key}"`, true)
    }
    let valStart = colon + 1
    while (valStart < cr && (buf[valStart] === SPACE || buf[valStart] === TAB)) {
      valStart++
    }
    let valEnd = cr
    while (valEnd > valStart && (buf[valEnd - 1] === SPACE || buf[valEnd - 1] === TAB)) {
      valEnd--
    }
    const val = valStart < valEnd ? decoder.decode(buf.subarray(valStart, valEnd)) : ''
    if (!isValidHeaderValue(val)) {
      throw new NatsProtocolError(ERR_INVALID_SYNTAX, 'Invalid NATS/1.0 header value on wire', true)
    }
    hdrs.append(key, val)
    pos = cr + 2
  }

  throw new NatsProtocolError(ERR_INVALID_SYNTAX, 'Missing terminating CRLF in NATS/1.0 headers', true)
}
