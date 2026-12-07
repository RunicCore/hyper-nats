import { ERR_INVALID_CONFIG, ERR_PROTOCOL_OP, NatsConnectionError, NatsProtocolError } from './errors.ts'
import {
  parseJsonObject,
  readBoolean,
  readNumber,
  readString,
  readStringArray,
} from './protocol/json.ts'

export type NatsTlsVerification = 'full' | 'ca' | 'insecure'

export type TlsCheckServerIdentity = (
  hostname: string,
  cert: { readonly raw?: Uint8Array },
) => Error | undefined

export type NatsTlsConfig =
  | { readonly mode: 'off' }
  | {
      readonly mode: 'auto'
      readonly ca?: string
      readonly cert?: string
      readonly key?: string
      readonly servername?: string
      readonly verification?: NatsTlsVerification
      readonly rejectUnauthorized?: boolean
      readonly checkServerIdentity?: TlsCheckServerIdentity
    }
  | {
      readonly mode: 'starttls'
      readonly ca?: string
      readonly cert?: string
      readonly key?: string
      readonly servername?: string
      readonly verification?: NatsTlsVerification
      readonly rejectUnauthorized?: boolean
      readonly checkServerIdentity?: TlsCheckServerIdentity
    }
  | {
      readonly mode: 'tls-first'
      readonly ca?: string
      readonly cert?: string
      readonly key?: string
      readonly servername?: string
      readonly verification?: NatsTlsVerification
      readonly rejectUnauthorized?: boolean
      readonly checkServerIdentity?: TlsCheckServerIdentity
    }

export type NatsAuthConfig =
  | { readonly kind: 'none' }
  | { readonly kind: 'token'; readonly token: string }
  | { readonly kind: 'userpass'; readonly user: string; readonly pass: string }
  | { readonly kind: 'nkey'; readonly seed: string | Uint8Array }
  | {
      readonly kind: 'jwt'
      readonly jwt: string | (() => string | Promise<string>)
      readonly seed: string | Uint8Array
    }
  | { readonly kind: 'creds'; readonly creds: string | (() => string | Promise<string>) }

export interface ParsedServerUrl {
  readonly scheme: 'nats' | 'tls'
  readonly host: string
  readonly port: number
  readonly user?: string
  readonly pass?: string
  readonly token?: string
  readonly raw: string
}

export interface ServerInfo {
  readonly server_id: string
  readonly server_name?: string
  readonly version: string
  readonly go?: string
  readonly host?: string
  readonly port?: number
  readonly headers?: boolean
  readonly max_payload: number
  readonly proto?: number
  readonly client_id?: number
  readonly auth_required?: boolean
  readonly tls_required?: boolean
  readonly tls_verify?: boolean
  readonly tls_available?: boolean
  readonly connect_urls?: readonly string[]
  readonly ws_connect_urls?: readonly string[]
  readonly ldm?: boolean
  readonly git_commit?: string
  readonly jetstream?: boolean
  readonly ip?: string
  readonly client_ip?: string
  readonly nonce?: string
  readonly cluster?: string
  readonly domain?: string
}

export interface NatsTransport {
  write(chunk: Uint8Array, cb?: (err?: Error | null) => void): boolean
  cork(): void
  uncork(): void
  end(cb?: () => void): void
  destroy(err?: Error): void
  onData(handler: (chunk: Uint8Array) => void): void
  onClose(handler: (hadError: boolean) => void): void
  onError(handler: (err: Error) => void): void
  upgradeTls?(tls: NatsTlsConfig, host: string, connectTimeoutMs?: number): Promise<void>
}

export type NatsTransportFactory = (
  url: ParsedServerUrl,
  tls: NatsTlsConfig,
  connectTimeoutMs: number,
) => Promise<NatsTransport>

export interface NatsConnectionOptions {
  readonly servers?: string | readonly string[]
  readonly name?: string
  readonly tls?: NatsTlsConfig
  readonly auth?: NatsAuthConfig
  readonly reconnect?: boolean
  readonly maxReconnectAttempts?: number
  readonly reconnectTimeWaitMs?: number
  readonly reconnectJitterMs?: number
  readonly pingIntervalMs?: number
  readonly maxPingsOut?: number
  readonly connectTimeoutMs?: number
  readonly maxReconnectBufBytes?: number
  readonly noRandomize?: boolean
  readonly noEcho?: boolean
  readonly inboxPrefix?: string
  readonly transportFactory?: NatsTransportFactory
  readonly randomFn?: () => number
}

export function isIpLiteral(host: string): boolean {
  const len = host.length
  if (len === 0) return false
  // IPv6 literal contains ':'
  if (host.indexOf(':') !== -1) return true
  // Check IPv4 dotted-quad: 4 decimal octets 0..255
  let dots = 0
  let octetVal = 0
  let octetDigits = 0
  for (let i = 0; i < len; i++) {
    const c = host.charCodeAt(i)
    if (c === 46) {
      if (octetDigits === 0 || octetVal > 255) return false
      dots++
      if (dots > 3) return false
      octetVal = 0
      octetDigits = 0
    } else if (c >= 48 && c <= 57) {
      octetDigits++
      if (octetDigits > 3) return false
      octetVal = octetVal * 10 + (c - 48)
    } else {
      return false
    }
  }
  return dots === 3 && octetDigits > 0 && octetVal <= 255
}

export function validateTlsConfig(tls: NatsTlsConfig): void {
  if (tls.mode === 'off') return
  const v = tls.verification
  if (v === undefined) return
  if (v === 'full' && tls.rejectUnauthorized === false) {
    throw new NatsConnectionError(
      ERR_INVALID_CONFIG,
      'Conflicting TLS config: verification "full" cannot be combined with rejectUnauthorized: false',
    )
  }
  if (v === 'ca') {
    if (tls.rejectUnauthorized === false) {
      throw new NatsConnectionError(
        ERR_INVALID_CONFIG,
        'Conflicting TLS config: verification "ca" cannot be combined with rejectUnauthorized: false',
      )
    }
    if (tls.checkServerIdentity !== undefined) {
      throw new NatsConnectionError(
        ERR_INVALID_CONFIG,
        'Conflicting TLS config: verification "ca" cannot be combined with custom checkServerIdentity',
      )
    }
  }
  if (v === 'insecure') {
    if (tls.rejectUnauthorized === true) {
      throw new NatsConnectionError(
        ERR_INVALID_CONFIG,
        'Conflicting TLS config: verification "insecure" cannot be combined with rejectUnauthorized: true',
      )
    }
    if (tls.checkServerIdentity !== undefined) {
      throw new NatsConnectionError(
        ERR_INVALID_CONFIG,
        'Conflicting TLS config: verification "insecure" cannot be combined with custom checkServerIdentity',
      )
    }
  }
}

export function parseServerUrl(rawInput: string): ParsedServerUrl {
  const trimmed = rawInput.trim()
  if (trimmed.length === 0) {
    throw new NatsConnectionError(ERR_INVALID_CONFIG, 'Server URL cannot be empty')
  }

  let scheme: 'nats' | 'tls' = 'nats'
  let pos = 0

  const schemeIdx = trimmed.indexOf('://')
  if (schemeIdx !== -1) {
    const schemeStr = trimmed.slice(0, schemeIdx).toLowerCase()
    if (schemeStr === 'nats') {
      scheme = 'nats'
    } else if (schemeStr === 'tls') {
      scheme = 'tls'
    } else {
      throw new NatsConnectionError(
        ERR_INVALID_CONFIG,
        `Unsupported NATS URL scheme "${schemeStr}" in "${rawInput}"`,
      )
    }
    pos = schemeIdx + 3
  }

  // Strip trailing slash if present
  let end = trimmed.length
  while (end > pos && trimmed.charCodeAt(end - 1) === 47) {
    end--
  }
  if (pos >= end) {
    throw new NatsConnectionError(ERR_INVALID_CONFIG, `Missing host in server URL "${rawInput}"`)
  }

  // Reject whitespace or path characters inside authority
  for (let i = pos; i < end; i++) {
    const c = trimmed.charCodeAt(i)
    if (c <= 32 || c >= 127 || c === 47) {
      throw new NatsConnectionError(
        ERR_INVALID_CONFIG,
        `Invalid character in server URL "${rawInput}"`,
      )
    }
  }

  // Parse optional userinfo before last '@'
  let user: string | undefined
  let pass: string | undefined
  let token: string | undefined
  const atIdx = trimmed.lastIndexOf('@', end - 1)
  if (atIdx >= pos) {
    const userInfo = trimmed.slice(pos, atIdx)
    if (userInfo.length === 0) {
      throw new NatsConnectionError(
        ERR_INVALID_CONFIG,
        `Empty credentials in server URL "${rawInput}"`,
      )
    }
    const colonIdx = userInfo.indexOf(':')
    if (colonIdx !== -1) {
      user = decodeURIComponentSafe(userInfo.slice(0, colonIdx), rawInput)
      pass = decodeURIComponentSafe(userInfo.slice(colonIdx + 1), rawInput)
    } else {
      token = decodeURIComponentSafe(userInfo, rawInput)
    }
    pos = atIdx + 1
  }

  if (pos >= end) {
    throw new NatsConnectionError(ERR_INVALID_CONFIG, `Missing host in server URL "${rawInput}"`)
  }

  let host = ''
  let port = 4222

  if (trimmed.charCodeAt(pos) === 91) {
    // IPv6 literal [::1] or [::1]:4222
    const closeBracket = trimmed.indexOf(']', pos + 1)
    if (closeBracket === -1 || closeBracket >= end) {
      throw new NatsConnectionError(
        ERR_INVALID_CONFIG,
        `Unclosed IPv6 bracket in server URL "${rawInput}"`,
      )
    }
    host = trimmed.slice(pos + 1, closeBracket)
    if (host.length === 0) {
      throw new NatsConnectionError(
        ERR_INVALID_CONFIG,
        `Empty IPv6 host in server URL "${rawInput}"`,
      )
    }
    const afterBracket = closeBracket + 1
    if (afterBracket < end) {
      if (trimmed.charCodeAt(afterBracket) !== 58) {
        throw new NatsConnectionError(
          ERR_INVALID_CONFIG,
          `Expected ':' after IPv6 host in server URL "${rawInput}"`,
        )
      }
      port = parsePort(trimmed.slice(afterBracket + 1, end), rawInput)
    }
  } else {
    const colonIdx = trimmed.indexOf(':', pos)
    if (colonIdx !== -1 && colonIdx < end) {
      // Check for multiple colons (unbracketed IPv6)
      if (trimmed.indexOf(':', colonIdx + 1) !== -1) {
        throw new NatsConnectionError(
          ERR_INVALID_CONFIG,
          `IPv6 host must be enclosed in brackets in server URL "${rawInput}"`,
        )
      }
      host = trimmed.slice(pos, colonIdx)
      port = parsePort(trimmed.slice(colonIdx + 1, end), rawInput)
    } else {
      host = trimmed.slice(pos, end)
    }
    if (host.length === 0) {
      throw new NatsConnectionError(ERR_INVALID_CONFIG, `Empty host in server URL "${rawInput}"`)
    }
  }

  return {
    scheme,
    host,
    port,
    user,
    pass,
    token,
    raw: trimmed,
  }
}

function decodeURIComponentSafe(value: string, rawInput: string): string {
  try {
    return decodeURIComponent(value)
  } catch (err) {
    throw new NatsConnectionError(
      ERR_INVALID_CONFIG,
      `Invalid percent-encoding in server URL "${rawInput}"`,
      { cause: err },
    )
  }
}

function parsePort(portStr: string, rawInput: string): number {
  if (portStr.length === 0 || portStr.length > 5) {
    throw new NatsConnectionError(ERR_INVALID_CONFIG, `Invalid port in server URL "${rawInput}"`)
  }
  let val = 0
  for (let i = 0; i < portStr.length; i++) {
    const c = portStr.charCodeAt(i)
    if (c < 48 || c > 57) {
      throw new NatsConnectionError(ERR_INVALID_CONFIG, `Invalid port in server URL "${rawInput}"`)
    }
    val = val * 10 + (c - 48)
  }
  if (val < 1 || val > 65535) {
    throw new NatsConnectionError(
      ERR_INVALID_CONFIG,
      `Port out of range (${val}) in server URL "${rawInput}"`,
    )
  }
  return val
}

export function parseServerInfo(jsonText: string): ServerInfo {
  const map = parseJsonObject(jsonText)
  if (map === null) {
    throw new NatsProtocolError(ERR_PROTOCOL_OP, 'Invalid INFO JSON payload', true)
  }
  const serverId = readString(map, 'server_id')
  const version = readString(map, 'version')
  const maxPayload = readNumber(map, 'max_payload')
  if (serverId === undefined || version === undefined || maxPayload === undefined) {
    throw new NatsProtocolError(
      ERR_PROTOCOL_OP,
      'INFO JSON missing required fields (server_id, version, max_payload)',
      true,
    )
  }
  return {
    server_id: serverId,
    server_name: readString(map, 'server_name'),
    version,
    go: readString(map, 'go'),
    host: readString(map, 'host'),
    port: readNumber(map, 'port'),
    headers: readBoolean(map, 'headers'),
    max_payload: maxPayload,
    proto: readNumber(map, 'proto'),
    client_id: readNumber(map, 'client_id'),
    auth_required: readBoolean(map, 'auth_required'),
    tls_required: readBoolean(map, 'tls_required'),
    tls_verify: readBoolean(map, 'tls_verify'),
    tls_available: readBoolean(map, 'tls_available'),
    connect_urls: readStringArray(map, 'connect_urls'),
    ws_connect_urls: readStringArray(map, 'ws_connect_urls'),
    ldm: readBoolean(map, 'ldm'),
    git_commit: readString(map, 'git_commit'),
    jetstream: readBoolean(map, 'jetstream'),
    ip: readString(map, 'ip'),
    client_ip: readString(map, 'client_ip'),
    nonce: readString(map, 'nonce'),
    cluster: readString(map, 'cluster'),
    domain: readString(map, 'domain'),
  }
}
