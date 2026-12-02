import { ERR_INVALID_NKEY, NatsProtocolError } from '../errors.ts'
import { ed25519PublicKeyFromSeed, ed25519Sign, ed25519Verify } from './ed25519.ts'

export const PREFIX_BYTE_SEED = 18 << 3 // 'S'
export const PREFIX_BYTE_PRIVATE = 15 << 3 // 'P'
export const PREFIX_BYTE_SERVER = 13 << 3 // 'N'
export const PREFIX_BYTE_CLUSTER = 2 << 3 // 'C'
export const PREFIX_BYTE_ACCOUNT = 0 << 3 // 'A'
export const PREFIX_BYTE_USER = 20 << 3 // 'U'
export const PREFIX_BYTE_OPERATOR = 14 << 3 // 'O'

const BASE32_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567'
const BASE64URL_ALPHABET = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_'

function isValidPublicPrefix(prefix: number): boolean {
  return (
    prefix === PREFIX_BYTE_SERVER ||
    prefix === PREFIX_BYTE_CLUSTER ||
    prefix === PREFIX_BYTE_ACCOUNT ||
    prefix === PREFIX_BYTE_USER ||
    prefix === PREFIX_BYTE_OPERATOR
  )
}

export function crc16Xmodem(data: Uint8Array, len = data.length): number {
  let crc = 0
  for (let i = 0; i < len; i++) {
    crc ^= (data[i] ?? 0) << 8
    for (let bit = 0; bit < 8; bit++) {
      if ((crc & 0x8000) !== 0) {
        crc = ((crc << 1) ^ 0x1021) & 0xffff
      } else {
        crc = (crc << 1) & 0xffff
      }
    }
  }
  return crc
}

function base32CharValue(c: number): number {
  if (c >= 65 && c <= 90) return c - 65 // A-Z
  if (c >= 50 && c <= 55) return c - 50 + 26 // 2-7
  return -1
}

export function base32Encode(bytes: Uint8Array): string {
  let out = ''
  let bits = 0
  let value = 0
  for (let i = 0; i < bytes.length; i++) {
    value = (value << 8) | (bytes[i] ?? 0)
    bits += 8
    while (bits >= 5) {
      bits -= 5
      out += BASE32_ALPHABET.charAt((value >> bits) & 31)
    }
  }
  if (bits > 0) {
    out += BASE32_ALPHABET.charAt((value << (5 - bits)) & 31)
  }
  return out
}

export function base32Decode(input: Uint8Array): Uint8Array {
  let end = input.length
  while (end > 0 && input[end - 1] === 61) {
    end--
  }
  const outLen = Math.floor((end * 5) / 8)
  const out = new Uint8Array(outLen)
  let bits = 0
  let value = 0
  let outPos = 0
  for (let i = 0; i < end; i++) {
    const v = base32CharValue(input[i] ?? 0)
    if (v === -1) {
      throw new NatsProtocolError(ERR_INVALID_NKEY, 'Invalid Base32 character in NKey', true)
    }
    value = (value << 5) | v
    bits += 5
    if (bits >= 8) {
      bits -= 8
      out[outPos] = (value >> bits) & 0xff
      outPos++
    }
  }
  return out
}

export function base64UrlEncode(bytes: Uint8Array): string {
  let out = ''
  const len = bytes.length
  let i = 0
  while (i + 2 < len) {
    const b0 = bytes[i] ?? 0
    const b1 = bytes[i + 1] ?? 0
    const b2 = bytes[i + 2] ?? 0
    out += BASE64URL_ALPHABET.charAt(b0 >> 2)
    out += BASE64URL_ALPHABET.charAt(((b0 & 3) << 4) | (b1 >> 4))
    out += BASE64URL_ALPHABET.charAt(((b1 & 15) << 2) | (b2 >> 6))
    out += BASE64URL_ALPHABET.charAt(b2 & 63)
    i += 3
  }
  const rem = len - i
  if (rem === 1) {
    const b0 = bytes[i] ?? 0
    out += BASE64URL_ALPHABET.charAt(b0 >> 2)
    out += BASE64URL_ALPHABET.charAt((b0 & 3) << 4)
  } else if (rem === 2) {
    const b0 = bytes[i] ?? 0
    const b1 = bytes[i + 1] ?? 0
    out += BASE64URL_ALPHABET.charAt(b0 >> 2)
    out += BASE64URL_ALPHABET.charAt(((b0 & 3) << 4) | (b1 >> 4))
    out += BASE64URL_ALPHABET.charAt((b1 & 15) << 2)
  }
  return out
}

export function encodeSeed(rolePrefix: number, rawSeed: Uint8Array): string {
  if (!isValidPublicPrefix(rolePrefix)) {
    throw new NatsProtocolError(ERR_INVALID_NKEY, 'Invalid NKey role prefix', true)
  }
  if (rawSeed.length !== 32) {
    throw new NatsProtocolError(ERR_INVALID_NKEY, 'Raw NKey seed must be 32 bytes', true)
  }
  const payload = new Uint8Array(36)
  payload[0] = (PREFIX_BYTE_SEED & 248) | (rolePrefix >> 5)
  payload[1] = (rolePrefix & 31) << 3
  payload.set(rawSeed, 2)
  const crc = crc16Xmodem(payload, 34)
  payload[34] = crc & 0xff
  payload[35] = (crc >> 8) & 0xff
  const encoded = base32Encode(payload)
  payload.fill(0)
  return encoded
}

export function encodePublicKey(rolePrefix: number, rawPubKey: Uint8Array): string {
  if (!isValidPublicPrefix(rolePrefix)) {
    throw new NatsProtocolError(ERR_INVALID_NKEY, 'Invalid NKey public prefix', true)
  }
  if (rawPubKey.length !== 32) {
    throw new NatsProtocolError(ERR_INVALID_NKEY, 'Raw NKey public key must be 32 bytes', true)
  }
  const payload = new Uint8Array(35)
  payload[0] = rolePrefix
  payload.set(rawPubKey, 1)
  const crc = crc16Xmodem(payload, 33)
  payload[33] = crc & 0xff
  payload[34] = (crc >> 8) & 0xff
  return base32Encode(payload)
}

export interface DecodedSeed {
  readonly prefix: number
  readonly rawSeed: Uint8Array
}

export function decodeSeed(seedInput: string | Uint8Array): DecodedSeed {
  const bytes = typeof seedInput === 'string' ? new TextEncoder().encode(seedInput.trim()) : seedInput
  const decoded = base32Decode(bytes)
  if (decoded.length !== 36) {
    decoded.fill(0)
    throw new NatsProtocolError(ERR_INVALID_NKEY, `Invalid NKey seed length: ${decoded.length}`, true)
  }
  const expectedCrc = (decoded[34] ?? 0) | ((decoded[35] ?? 0) << 8)
  const actualCrc = crc16Xmodem(decoded, 34)
  if (expectedCrc !== actualCrc) {
    decoded.fill(0)
    throw new NatsProtocolError(ERR_INVALID_NKEY, 'NKey seed CRC16 checksum mismatch', true)
  }
  const b0 = decoded[0] ?? 0
  const b1 = decoded[1] ?? 0
  const seedPrefix = b0 & 248
  const rolePrefix = ((b0 & 7) << 5) | ((b1 & 248) >> 3)
  if (seedPrefix !== PREFIX_BYTE_SEED || !isValidPublicPrefix(rolePrefix)) {
    decoded.fill(0)
    throw new NatsProtocolError(ERR_INVALID_NKEY, 'Invalid NKey seed prefix', true)
  }
  const rawSeed = decoded.slice(2, 34)
  decoded.fill(0)
  return { prefix: rolePrefix, rawSeed }
}

export function decodePublicKey(pubKeyStr: string): { readonly prefix: number; readonly rawPubKey: Uint8Array } {
  const bytes = new TextEncoder().encode(pubKeyStr.trim())
  const decoded = base32Decode(bytes)
  if (decoded.length !== 35) {
    throw new NatsProtocolError(ERR_INVALID_NKEY, `Invalid NKey public key length: ${decoded.length}`, true)
  }
  const expectedCrc = (decoded[33] ?? 0) | ((decoded[34] ?? 0) << 8)
  const actualCrc = crc16Xmodem(decoded, 33)
  if (expectedCrc !== actualCrc) {
    throw new NatsProtocolError(ERR_INVALID_NKEY, 'NKey public key CRC16 checksum mismatch', true)
  }
  const prefix = decoded[0] ?? 0
  if (!isValidPublicPrefix(prefix)) {
    throw new NatsProtocolError(ERR_INVALID_NKEY, 'Invalid NKey public key prefix', true)
  }
  return { prefix, rawPubKey: decoded.slice(1, 33) }
}

export class NKeyPair {
  private readonly rolePrefix: number
  private readonly rawSeed: Uint8Array
  private readonly rawPubKey: Uint8Array
  private readonly encodedPubKey: string
  private cleared: boolean

  private constructor(rolePrefix: number, rawSeed: Uint8Array) {
    this.rolePrefix = rolePrefix
    this.rawSeed = rawSeed
    this.rawPubKey = ed25519PublicKeyFromSeed(rawSeed)
    this.encodedPubKey = encodePublicKey(rolePrefix, this.rawPubKey)
    this.cleared = false
  }

  static fromSeed(seed: string | Uint8Array): NKeyPair {
    const decoded = decodeSeed(seed)
    return new NKeyPair(decoded.prefix, decoded.rawSeed)
  }

  getPublicKey(): string {
    return this.encodedPubKey
  }

  getPublicKeyBytes(): Uint8Array {
    return this.rawPubKey.slice()
  }

  getRolePrefix(): number {
    return this.rolePrefix
  }

  sign(input: Uint8Array): Uint8Array {
    if (this.cleared) {
      throw new NatsProtocolError(ERR_INVALID_NKEY, 'NKeyPair has been cleared', true)
    }
    return ed25519Sign(this.rawSeed, input)
  }

  signNonceBase64Url(nonce: string): string {
    const sig = this.sign(new TextEncoder().encode(nonce))
    return base64UrlEncode(sig)
  }

  verify(input: Uint8Array, signature: Uint8Array): boolean {
    return ed25519Verify(signature, input, this.rawPubKey)
  }

  clear(): void {
    if (!this.cleared) {
      this.rawSeed.fill(0)
      this.cleared = true
    }
  }
}
