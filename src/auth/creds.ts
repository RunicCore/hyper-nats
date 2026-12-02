import { ERR_AUTH_FAILED, NatsConnectionError } from '../errors.ts'

export interface ParsedCreds {
  readonly jwt: string
  readonly seed: string
}

function isFenceLine(line: string, keyword: string, kind: 'BEGIN' | 'END'): boolean {
  const trimmed = line.trim()
  let startDashes = 0
  while (startDashes < trimmed.length && trimmed.charCodeAt(startDashes) === 45) {
    startDashes++
  }
  if (startDashes !== 5 && startDashes !== 6) return false

  let endDashes = 0
  while (
    endDashes < trimmed.length - startDashes &&
    trimmed.charCodeAt(trimmed.length - 1 - endDashes) === 45
  ) {
    endDashes++
  }
  if (endDashes !== 5 && endDashes !== 6) return false

  const inner = trimmed.slice(startDashes, trimmed.length - endDashes).trim()
  return inner === `${kind} ${keyword}`
}

function extractBlock(lines: readonly string[], keyword: string): string | undefined {
  let inBlock = false
  let body = ''
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i]
    if (line === undefined) continue
    if (!inBlock) {
      if (isFenceLine(line, keyword, 'BEGIN')) {
        inBlock = true
      }
    } else {
      if (isFenceLine(line, keyword, 'END')) {
        return body.trim()
      }
      const trimmed = line.trim()
      if (trimmed.length > 0) {
        body += trimmed
      }
    }
  }
  return undefined
}

export function parseCreds(credsContent: string): ParsedCreds {
  const lines = credsContent.split('\n')
  const jwt = extractBlock(lines, 'NATS USER JWT')
  const seed = extractBlock(lines, 'USER NKEY SEED')
  if (jwt === undefined || jwt.length === 0) {
    throw new NatsConnectionError(
      ERR_AUTH_FAILED,
      'Missing or empty NATS USER JWT block in credentials',
    )
  }
  if (seed === undefined || seed.length === 0) {
    throw new NatsConnectionError(
      ERR_AUTH_FAILED,
      'Missing or empty USER NKEY SEED block in credentials',
    )
  }
  return { jwt, seed }
}
