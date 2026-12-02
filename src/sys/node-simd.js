export const U8x16 = {
  findByte(buf, byteOffset, byte) {
    if (!Number.isInteger(byteOffset) || byteOffset < 0 || byteOffset > buf.length) {
      throw new RangeError(`U8x16.findByte: byteOffset ${byteOffset} out of range 0..${buf.length}`)
    }
    if (byteOffset === buf.length) return -1
    return buf.indexOf(byte & 0xff, byteOffset)
  },
}
