import { ERR_INVALID_SYNTAX, NatsProtocolError } from '../errors.ts'

function isAsciiDigit(c: number): boolean {
  return c >= 48 && c <= 57
}

function isAsciiAlpha(c: number): boolean {
  return (c >= 65 && c <= 90) || (c >= 97 && c <= 122)
}

function isAsciiAlnum(c: number): boolean {
  return isAsciiDigit(c) || isAsciiAlpha(c)
}

function isKvKeyChar(c: number): boolean {
  // [-/_=.a-zA-Z0-9]
  return isAsciiAlnum(c) || c === 45 || c === 47 || c === 95 || c === 61 || c === 46
}

function isIdentifierChar(c: number): boolean {
  // [a-zA-Z0-9_-]
  return isAsciiAlnum(c) || c === 45 || c === 95
}

export function isValidSubject(subject: string, allowWildcards: boolean): boolean {
  const len = subject.length
  if (len === 0) return false
  let tokenStart = 0
  for (let i = 0; i <= len; i++) {
    const isEnd = i === len
    const c = isEnd ? 46 : subject.charCodeAt(i)
    if (c === 46) {
      const tokenLen = i - tokenStart
      if (tokenLen === 0) return false
      if (tokenLen === 1) {
        const tc = subject.charCodeAt(tokenStart)
        if (tc === 42) {
          if (!allowWildcards) return false
        } else if (tc === 62) {
          if (!allowWildcards || !isEnd) return false
        }
      } else {
        for (let j = tokenStart; j < i; j++) {
          const tc = subject.charCodeAt(j)
          if (tc === 42 || tc === 62) return false
        }
      }
      tokenStart = i + 1
    } else {
      // Must be printable non-whitespace ASCII (0x21..0x7e)
      if (c <= 32 || c >= 127) return false
    }
  }
  return true
}

export function validateSubject(subject: string, allowWildcards = false): void {
  if (!isValidSubject(subject, allowWildcards)) {
    throw new NatsProtocolError(
      ERR_INVALID_SYNTAX,
      `Invalid NATS ${allowWildcards ? 'subscribe' : 'publish'} subject: "${subject}"`,
      false,
    )
  }
}

export function validatePublishSubject(subject: string): void {
  validateSubject(subject, false)
}

export function validateSubscribeSubject(subject: string): void {
  validateSubject(subject, true)
}

export function isValidQueueGroup(queue: string): boolean {
  const len = queue.length
  if (len === 0) return false
  for (let i = 0; i < len; i++) {
    const c = queue.charCodeAt(i)
    if (c <= 32 || c >= 127) return false
  }
  return true
}

export function validateQueueGroup(queue: string): void {
  if (!isValidQueueGroup(queue)) {
    throw new NatsProtocolError(
      ERR_INVALID_SYNTAX,
      `Invalid NATS queue group: "${queue}"`,
      false,
    )
  }
}

export function isValidKvBucket(bucket: string): boolean {
  const len = bucket.length
  if (len === 0) return false
  for (let i = 0; i < len; i++) {
    if (!isIdentifierChar(bucket.charCodeAt(i))) return false
  }
  return true
}

export function validateKvBucket(bucket: string): void {
  if (!isValidKvBucket(bucket)) {
    throw new NatsProtocolError(
      ERR_INVALID_SYNTAX,
      `Invalid KV bucket name: "${bucket}"`,
      false,
    )
  }
}

export function isValidKvKey(key: string, allowWildcards = false): boolean {
  const len = key.length
  if (len === 0) return false
  if (key.charCodeAt(0) === 46 || key.charCodeAt(len - 1) === 46) return false
  let tokenStart = 0
  for (let i = 0; i <= len; i++) {
    const isEnd = i === len
    const c = isEnd ? 46 : key.charCodeAt(i)
    if (c === 46) {
      const tokenLen = i - tokenStart
      if (tokenLen === 0) return false
      if (tokenLen === 1) {
        const tc = key.charCodeAt(tokenStart)
        if (tc === 42) {
          if (!allowWildcards) return false
        } else if (tc === 62) {
          if (!allowWildcards || !isEnd) return false
        } else if (!isKvKeyChar(tc)) {
          return false
        }
      } else {
        for (let j = tokenStart; j < i; j++) {
          const tc = key.charCodeAt(j)
          if (!isKvKeyChar(tc) || tc === 46) return false
        }
      }
      tokenStart = i + 1
    } else if (!allowWildcards && !isKvKeyChar(c)) {
      return false
    } else if (allowWildcards && !isKvKeyChar(c) && c !== 42 && c !== 62) {
      return false
    }
  }
  return true
}

export function validateKvKey(key: string): void {
  if (!isValidKvKey(key, false)) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, `Invalid KV key: "${key}"`, false)
  }
}

export function validateKvFilter(filter: string): void {
  if (!isValidKvKey(filter, true)) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, `Invalid KV filter: "${filter}"`, false)
  }
}

export function isValidServiceName(name: string): boolean {
  const len = name.length
  if (len === 0) return false
  for (let i = 0; i < len; i++) {
    if (!isIdentifierChar(name.charCodeAt(i))) return false
  }
  return true
}

export function validateServiceName(name: string): void {
  if (!isValidServiceName(name)) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, `Invalid service name: "${name}"`, false)
  }
}

export function isValidSemver(version: string): boolean {
  const len = version.length
  if (len === 0) return false
  let i = 0
  // Parse 3 numeric identifiers separated by '.'
  for (let part = 0; part < 3; part++) {
    if (i >= len) return false
    const start = i
    if (version.charCodeAt(i) === 48) {
      i++
      if (i < len && isAsciiDigit(version.charCodeAt(i))) return false
    } else {
      while (i < len && isAsciiDigit(version.charCodeAt(i))) i++
    }
    if (i === start) return false
    if (part < 2) {
      if (i >= len || version.charCodeAt(i) !== 46) return false
      i++
    }
  }
  // Optional -prerelease
  if (i < len && version.charCodeAt(i) === 45) {
    i++
    if (i >= len) return false
    let idStart = i
    while (i < len && version.charCodeAt(i) !== 43) {
      const c = version.charCodeAt(i)
      if (c === 46) {
        if (i === idStart) return false
        idStart = i + 1
      } else if (!isAsciiAlnum(c) && c !== 45) {
        return false
      }
      i++
    }
    if (i === idStart) return false
  }
  // Optional +build
  if (i < len && version.charCodeAt(i) === 43) {
    i++
    if (i >= len) return false
    let idStart = i
    while (i < len) {
      const c = version.charCodeAt(i)
      if (c === 46) {
        if (i === idStart) return false
        idStart = i + 1
      } else if (!isAsciiAlnum(c) && c !== 45) {
        return false
      }
      i++
    }
    if (i === idStart) return false
  }
  return i === len
}

export function validateSemver(version: string): void {
  if (!isValidSemver(version)) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, `Invalid semantic version: "${version}"`, false)
  }
}

export function isValidHeaderKey(key: string): boolean {
  const len = key.length
  if (len === 0) return false
  for (let i = 0; i < len; i++) {
    const c = key.charCodeAt(i)
    // Printable ASCII 0x21..0x7e excluding ':' (0x3a)
    if (c <= 32 || c >= 127 || c === 58) return false
  }
  return true
}

export function validateHeaderKey(key: string): void {
  if (!isValidHeaderKey(key)) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, `Invalid NATS header key: "${key}"`, false)
  }
}

export function isValidHeaderValue(value: string): boolean {
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i)
    if (c === 13 || c === 10) return false
  }
  return true
}

export function validateHeaderValue(value: string): void {
  if (!isValidHeaderValue(value)) {
    throw new NatsProtocolError(ERR_INVALID_SYNTAX, 'Invalid NATS header value: contains CR or LF', false)
  }
}
