import { randomBytes } from '#crypto'

const DIGITS = '0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ'
const BASE = 36
const PRE_LEN = 12
const SEQ_LEN = 10
const TOTAL_LEN = PRE_LEN + SEQ_LEN
const MAX_SEQ = 3656158440062976 // 36^10
const MIN_INC = 33
const MAX_INC = 333

export class Nuid {
  private readonly buf: Uint8Array
  private seq: number
  private inc: number

  constructor() {
    this.buf = new Uint8Array(TOTAL_LEN)
    this.seq = 0
    this.inc = MIN_INC
    this.randomizePrefix()
    this.resetSequential()
  }

  private randomizePrefix(): void {
    const rnd = randomBytes(PRE_LEN)
    for (let i = 0; i < PRE_LEN; i++) {
      const b = rnd[i] ?? 0
      this.buf[i] = DIGITS.charCodeAt(b % BASE)
    }
  }

  private resetSequential(): void {
    const rnd = randomBytes(6)
    const r0 = rnd[0] ?? 0
    const r1 = rnd[1] ?? 0
    const r2 = rnd[2] ?? 0
    const r3 = rnd[3] ?? 0
    const r4 = rnd[4] ?? 0
    const r5 = rnd[5] ?? 0
    const seed = (((r0 * 256 + r1) * 256 + r2) * 256 + r3) * 256 + r4
    this.seq = seed % MAX_SEQ
    this.inc = MIN_INC + ((r4 * 256 + r5) % (MAX_INC - MIN_INC))
  }

  next(): string {
    this.seq += this.inc
    if (this.seq >= MAX_SEQ) {
      this.randomizePrefix()
      this.resetSequential()
    }
    let val = this.seq
    for (let i = TOTAL_LEN - 1; i >= PRE_LEN; i--) {
      this.buf[i] = DIGITS.charCodeAt(val % BASE)
      val = Math.floor(val / BASE)
    }
    let out = ''
    for (let i = 0; i < TOTAL_LEN; i++) {
      out += String.fromCharCode(this.buf[i] ?? 48)
    }
    return out
  }
}
