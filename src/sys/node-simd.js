export const U8x16 = {
  findByte(buf, byte, offset = 0) {
    const start = offset < 0 ? 0 : offset
    if (start >= buf.length) return -1
    return buf.indexOf(byte & 0xff, start)
  },
}
