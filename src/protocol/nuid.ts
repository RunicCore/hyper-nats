import { randomBytes } from '#crypto'

const DIGITS = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz'
const BASE = 62
const BASE_BIG = 62n
const UNBIASED_LIMIT = 248 // 62 * 4 = 248, eliminates modulo bias for byte values 0..255
const PRE_LEN = 12
const SEQ_LEN = 10
const TOTAL_LEN = PRE_LEN + SEQ_LEN
const MAX_SEQ = 839299365868340224n // 62^10
const MIN_INC = 33n
const MAX_INC = 333n
const INC_RANGE = MAX_INC - MIN_INC

export class Nuid {
  private readonly buf: Uint8Array
  private seq: bigint
  private inc: bigint

  constructor() {
    this.buf = new Uint8Array(TOTAL_LEN)
    this.seq = 0n
    this.inc = MIN_INC
    this.randomizePrefix()
    this.resetSequential()
  }

  private randomizePrefix(): void {
    let filled = 0
    while (filled < PRE_LEN) {
      const rnd = randomBytes(PRE_LEN * 2)
      for (let i = 0; i < rnd.length && filled < PRE_LEN; i++) {
        const b = rnd[i] ?? 255
        if (b < UNBIASED_LIMIT) {
          this.buf[filled] = DIGITS.charCodeAt(b % BASE)
          filled++
        }
      }
    }
  }

  private resetSequential(): void {
    const rnd = randomBytes(10)
    let seed = 0n
    for (let i = 0; i < 8; i++) {
      seed = (seed << 8n) | BigInt(rnd[i] ?? 0)
    }
    this.seq = seed % MAX_SEQ
    const incSeed = BigInt(((rnd[8] ?? 0) << 8) | (rnd[9] ?? 0))
    this.inc = MIN_INC + (incSeed % INC_RANGE)
  }

  next(): string {
    this.seq += this.inc
    if (this.seq >= MAX_SEQ) {
      this.randomizePrefix()
      this.resetSequential()
    }
    let val = this.seq
    for (let i = TOTAL_LEN - 1; i >= PRE_LEN; i--) {
      this.buf[i] = DIGITS.charCodeAt(Number(val % BASE_BIG))
      val = val / BASE_BIG
    }
    let out = ''
    for (let i = 0; i < TOTAL_LEN; i++) {
      out += String.fromCharCode(this.buf[i] ?? 48)
    }
    return out
  }
}
