import { createHash } from '#crypto'

interface ExtendedPoint {
  readonly x: bigint
  readonly y: bigint
  readonly z: bigint
  readonly t: bigint
}

interface Ed25519Curve {
  readonly p: bigint
  readonly l: bigint
  readonly d: bigint
  readonly iConst: bigint
  readonly base: ExtendedPoint
}

function mod(a: bigint, m: bigint): bigint {
  const r = a % m
  return r >= 0n ? r : r + m
}

function modPow(base: bigint, exp: bigint, m: bigint): bigint {
  let result = 1n
  let b = mod(base, m)
  let e = exp
  while (e > 0n) {
    if ((e & 1n) === 1n) {
      result = (result * b) % m
    }
    b = (b * b) % m
    e >>= 1n
  }
  return result
}

function modInverse(a: bigint, m: bigint): bigint {
  return modPow(a, m - 2n, m)
}

function createCurve(): Ed25519Curve {
  const p = (1n << 255n) - 19n
  const l = (1n << 252n) + 27742317777372353535851937790883648493n
  const d = mod(-121665n * modInverse(121666n, p), p)
  const iConst = modPow(2n, (p - 1n) >> 2n, p)
  const by = mod(4n * modInverse(5n, p), p)
  const by2 = mod(by * by, p)
  const u = mod(by2 - 1n, p)
  const v = mod(d * by2 + 1n, p)
  const x2 = mod(u * modInverse(v, p), p)
  let bx = modPow(x2, (p + 3n) >> 3n, p)
  if (mod(bx * bx - x2, p) !== 0n) {
    bx = mod(bx * iConst, p)
  }
  if ((bx & 1n) !== 0n) {
    bx = p - bx
  }
  const base: ExtendedPoint = {
    x: bx,
    y: by,
    z: 1n,
    t: mod(bx * by, p),
  }
  return { p, l, d, iConst, base }
}

function pointAdd(curve: Ed25519Curve, a: ExtendedPoint, b: ExtendedPoint): ExtendedPoint {
  const p = curve.p
  const aVal = mod((a.y - a.x) * (b.y - b.x), p)
  const bVal = mod((a.y + a.x) * (b.y + b.x), p)
  const cVal = mod(a.t * 2n * curve.d * b.t, p)
  const dVal = mod(a.z * 2n * b.z, p)
  const eVal = mod(bVal - aVal, p)
  const fVal = mod(dVal - cVal, p)
  const gVal = mod(dVal + cVal, p)
  const hVal = mod(bVal + aVal, p)
  return {
    x: mod(eVal * fVal, p),
    y: mod(gVal * hVal, p),
    z: mod(fVal * gVal, p),
    t: mod(eVal * hVal, p),
  }
}

function scalarMul(curve: Ed25519Curve, point: ExtendedPoint, scalar: bigint): ExtendedPoint {
  let result: ExtendedPoint = { x: 0n, y: 1n, z: 1n, t: 0n }
  let addend = point
  let k = scalar
  while (k > 0n) {
    if ((k & 1n) === 1n) {
      result = pointAdd(curve, result, addend)
    }
    addend = pointAdd(curve, addend, addend)
    k >>= 1n
  }
  return result
}

function pointEqual(curve: Ed25519Curve, a: ExtendedPoint, b: ExtendedPoint): boolean {
  const p = curve.p
  const xEq = mod(a.x * b.z - b.x * a.z, p) === 0n
  const yEq = mod(a.y * b.z - b.y * a.z, p) === 0n
  return xEq && yEq
}

function bytesToLeBigInt(bytes: Uint8Array): bigint {
  let out = 0n
  for (let i = bytes.length - 1; i >= 0; i--) {
    out = (out << 8n) | BigInt(bytes[i] ?? 0)
  }
  return out
}

function leBigIntToBytes32(val: bigint): Uint8Array {
  const out = new Uint8Array(32)
  let v = val
  for (let i = 0; i < 32; i++) {
    out[i] = Number(v & 0xffn)
    v >>= 8n
  }
  return out
}

function encodePoint(curve: Ed25519Curve, point: ExtendedPoint): Uint8Array {
  const p = curve.p
  const zInv = modInverse(point.z, p)
  const x = mod(point.x * zInv, p)
  const y = mod(point.y * zInv, p)
  const out = leBigIntToBytes32(y)
  if ((x & 1n) === 1n) {
    out[31] = (out[31] ?? 0) | 0x80
  }
  return out
}

function decodePoint(curve: Ed25519Curve, bytes: Uint8Array): ExtendedPoint | null {
  if (bytes.length !== 32) return null
  const p = curve.p
  const copy = bytes.slice()
  const last = copy[31] ?? 0
  const sign = (last & 0x80) >> 7
  copy[31] = last & 0x7f
  const y = bytesToLeBigInt(copy)
  if (y >= p) return null

  const y2 = mod(y * y, p)
  const u = mod(y2 - 1n, p)
  const v = mod(curve.d * y2 + 1n, p)
  const x2 = mod(u * modInverse(v, p), p)

  let x: bigint
  if (x2 === 0n) {
    if (sign === 1) return null
    x = 0n
  } else {
    x = modPow(x2, (p + 3n) >> 3n, p)
    if (mod(x * x - x2, p) !== 0n) {
      x = mod(x * curve.iConst, p)
    }
    if (mod(x * x - x2, p) !== 0n) {
      return null
    }
    if (Number(x & 1n) !== sign) {
      x = p - x
    }
  }
  return {
    x,
    y,
    z: 1n,
    t: mod(x * y, p),
  }
}

function sha512Concat(parts: readonly Uint8Array[]): Uint8Array {
  const hash = createHash('sha512')
  for (let i = 0; i < parts.length; i++) {
    const part = parts[i]
    if (part !== undefined && part.length > 0) {
      hash.update(part)
    }
  }
  const digest = hash.digest()
  const out = new Uint8Array(digest.length)
  out.set(digest)
  return out
}

function clampScalar(digest: Uint8Array): bigint {
  const clamped = digest.slice(0, 32)
  clamped[0] = (clamped[0] ?? 0) & 248
  clamped[31] = ((clamped[31] ?? 0) & 127) | 64
  const scalar = bytesToLeBigInt(clamped)
  clamped.fill(0)
  return scalar
}

export function ed25519PublicKeyFromSeed(seed: Uint8Array): Uint8Array {
  if (seed.length !== 32) {
    throw new Error(`Ed25519 seed must be 32 bytes, got ${seed.length}`)
  }
  const curve = createCurve()
  const digest = sha512Concat([seed])
  const scalar = clampScalar(digest)
  digest.fill(0)
  const pubPoint = scalarMul(curve, curve.base, scalar)
  return encodePoint(curve, pubPoint)
}

export function ed25519Sign(seed: Uint8Array, message: Uint8Array): Uint8Array {
  if (seed.length !== 32) {
    throw new Error(`Ed25519 seed must be 32 bytes, got ${seed.length}`)
  }
  const curve = createCurve()
  const digest = sha512Concat([seed])
  const s = clampScalar(digest)
  const prefix = digest.slice(32, 64)
  digest.fill(0)

  const pubKey = encodePoint(curve, scalarMul(curve, curve.base, s))
  const rHash = sha512Concat([prefix, message])
  prefix.fill(0)
  const r = mod(bytesToLeBigInt(rHash), curve.l)
  rHash.fill(0)

  const rBytes = encodePoint(curve, scalarMul(curve, curve.base, r))
  const kHash = sha512Concat([rBytes, pubKey, message])
  const k = mod(bytesToLeBigInt(kHash), curve.l)
  kHash.fill(0)

  const sVal = mod(r + k * s, curve.l)
  const sBytes = leBigIntToBytes32(sVal)

  const sig = new Uint8Array(64)
  sig.set(rBytes, 0)
  sig.set(sBytes, 32)
  return sig
}

export function ed25519Verify(
  signature: Uint8Array,
  message: Uint8Array,
  publicKey: Uint8Array,
): boolean {
  if (signature.length !== 64 || publicKey.length !== 32) {
    return false
  }
  const curve = createCurve()
  const rPoint = decodePoint(curve, signature.subarray(0, 32))
  if (rPoint === null) return false
  const aPoint = decodePoint(curve, publicKey)
  if (aPoint === null) return false

  const sVal = bytesToLeBigInt(signature.subarray(32, 64))
  if (sVal >= curve.l) return false

  const kHash = sha512Concat([signature.subarray(0, 32), publicKey, message])
  const k = mod(bytesToLeBigInt(kHash), curve.l)

  const lhs = scalarMul(curve, curve.base, sVal)
  const rhs = pointAdd(curve, rPoint, scalarMul(curve, aPoint, k))
  return pointEqual(curve, lhs, rhs)
}
