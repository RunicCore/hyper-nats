import { connect as netConnect, type Socket } from '#net'
import { connect as tlsConnect, type TLSSocket } from '#tls'
import {
  isIpLiteral,
  type NatsTlsConfig,
  type NatsTransport,
  type ParsedServerUrl,
  type TlsCheckServerIdentity,
  validateTlsConfig,
} from '../config.ts'
import {
  ERR_CONNECT_FAILED,
  ERR_CONNECT_TIMEOUT,
  ERR_TLS,
  NatsConnectionError,
  NatsTimeoutError,
} from '../errors.ts'

const DEFAULT_TLS_UPGRADE_TIMEOUT_MS = 10_000

interface ResolvedTlsOptions {
  readonly ca: string | undefined
  readonly cert: string | undefined
  readonly key: string | undefined
  readonly servername: string | undefined
  readonly rejectUnauthorized: boolean
  readonly checkServerIdentity: TlsCheckServerIdentity | undefined
}

function resolveTlsOptions(
  tlsConfig: Exclude<NatsTlsConfig, { readonly mode: 'off' }>,
  host: string,
): ResolvedTlsOptions {
  validateTlsConfig(tlsConfig)
  const verification = tlsConfig.verification
  let rejectUnauthorized: boolean
  if (verification === 'insecure') {
    rejectUnauthorized = false
  } else if (verification === 'full' || verification === 'ca') {
    rejectUnauthorized = true
  } else {
    rejectUnauthorized = tlsConfig.rejectUnauthorized ?? true
  }

  let checkServerIdentity: TlsCheckServerIdentity | undefined
  if (verification === 'ca') {
    checkServerIdentity = () => undefined
  } else {
    checkServerIdentity = tlsConfig.checkServerIdentity
  }

  const servername =
    tlsConfig.servername !== undefined
      ? tlsConfig.servername
      : isIpLiteral(host)
        ? undefined
        : host

  return {
    ca: tlsConfig.ca,
    cert: tlsConfig.cert,
    key: tlsConfig.key,
    servername,
    rejectUnauthorized,
    checkServerIdentity,
  }
}

export class TcpTlsTransport implements NatsTransport {
  private tcpSocket: Socket | undefined
  private tlsSocket: TLSSocket | undefined
  private readonly encoder: InstanceType<typeof TextEncoder>
  private dataHandler: ((chunk: Uint8Array) => void) | undefined
  private closeHandler: ((hadError: boolean) => void) | undefined
  private errorHandler: ((err: Error) => void) | undefined
  private boundData: ((chunk: Uint8Array | string) => void) | undefined
  private boundClose: ((hadError: boolean) => void) | undefined
  private boundError: ((err: Error) => void) | undefined

  constructor(tcpSocket: Socket | undefined, tlsSocket?: TLSSocket | undefined) {
    this.tcpSocket = tcpSocket
    this.tlsSocket = tlsSocket
    this.encoder = new TextEncoder()
    this.dataHandler = undefined
    this.closeHandler = undefined
    this.errorHandler = undefined
    this.boundData = undefined
    this.boundClose = undefined
    this.boundError = undefined
    this.attachListeners()
  }

  private attachListeners(): void {
    const onData = (chunk: Uint8Array | string): void => {
      if (this.dataHandler === undefined) return
      if (chunk instanceof Uint8Array) {
        this.dataHandler(chunk)
      } else {
        this.dataHandler(this.encoder.encode(chunk))
      }
    }
    const onClose = (hadError: boolean): void => {
      if (this.closeHandler !== undefined) {
        this.closeHandler(hadError)
      }
    }
    const onError = (err: Error): void => {
      if (this.errorHandler !== undefined) {
        if (this.tlsSocket !== undefined && !(err instanceof NatsConnectionError)) {
          const msg = err.message
          if (
            msg.includes('SSL') ||
            msg.includes('TLS') ||
            msg.includes('tlsv') ||
            msg.includes('certificate')
          ) {
            this.errorHandler(new NatsConnectionError(ERR_TLS, msg, { cause: err }))
            return
          }
        }
        this.errorHandler(err)
      }
    }
    this.boundData = onData
    this.boundClose = onClose
    this.boundError = onError
    if (this.tlsSocket !== undefined) {
      this.tlsSocket.on('data', onData)
      this.tlsSocket.on('close', onClose)
      this.tlsSocket.on('error', onError)
    } else if (this.tcpSocket !== undefined) {
      this.tcpSocket.on('data', onData)
      this.tcpSocket.on('close', onClose)
      this.tcpSocket.on('error', onError)
    }
  }

  private detachListeners(): void {
    const onData = this.boundData
    const onClose = this.boundClose
    const onError = this.boundError
    this.boundData = undefined
    this.boundClose = undefined
    this.boundError = undefined
    if (this.tlsSocket !== undefined) {
      if (onData !== undefined) this.tlsSocket.removeListener('data', onData)
      if (onClose !== undefined) this.tlsSocket.removeListener('close', onClose)
      if (onError !== undefined) this.tlsSocket.removeListener('error', onError)
    } else if (this.tcpSocket !== undefined) {
      if (onData !== undefined) this.tcpSocket.removeListener('data', onData)
      if (onClose !== undefined) this.tcpSocket.removeListener('close', onClose)
      if (onError !== undefined) this.tcpSocket.removeListener('error', onError)
    }
  }

  write(chunk: Uint8Array, cb?: (err?: Error | null) => void): boolean {
    if (this.tlsSocket !== undefined) {
      return cb !== undefined ? this.tlsSocket.write(chunk, cb) : this.tlsSocket.write(chunk)
    }
    if (this.tcpSocket !== undefined) {
      return cb !== undefined ? this.tcpSocket.write(chunk, cb) : this.tcpSocket.write(chunk)
    }
    return false
  }

  cork(): void {
    if (this.tlsSocket !== undefined) {
      this.tlsSocket.cork()
    } else if (this.tcpSocket !== undefined) {
      this.tcpSocket.cork()
    }
  }

  uncork(): void {
    if (this.tlsSocket !== undefined) {
      this.tlsSocket.uncork()
    } else if (this.tcpSocket !== undefined) {
      this.tcpSocket.uncork()
    }
  }

  end(cb?: () => void): void {
    if (this.tlsSocket !== undefined) {
      if (cb !== undefined) this.tlsSocket.end(cb)
      else this.tlsSocket.end()
    } else if (this.tcpSocket !== undefined) {
      if (cb !== undefined) this.tcpSocket.end(cb)
      else this.tcpSocket.end()
    }
  }

  destroy(err?: Error): void {
    this.detachListeners()
    this.dataHandler = undefined
    this.closeHandler = undefined
    this.errorHandler = undefined
    if (this.tlsSocket !== undefined) {
      this.tlsSocket.destroy(err)
    } else if (this.tcpSocket !== undefined) {
      this.tcpSocket.destroy(err)
    }
  }

  onData(handler: (chunk: Uint8Array) => void): void {
    this.dataHandler = handler
  }

  onClose(handler: (hadError: boolean) => void): void {
    this.closeHandler = handler
  }

  onError(handler: (err: Error) => void): void {
    this.errorHandler = handler
  }

  upgradeTls(
    tlsConfig: NatsTlsConfig,
    host: string,
    connectTimeoutMs = DEFAULT_TLS_UPGRADE_TIMEOUT_MS,
  ): Promise<void> {
    if (tlsConfig.mode === 'off') {
      return Promise.reject(
        new NatsConnectionError(ERR_TLS, 'TLS upgrade requested while TLS mode is "off"'),
      )
    }
    let resolved: ResolvedTlsOptions
    try {
      resolved = resolveTlsOptions(tlsConfig, host)
    } catch (err) {
      return Promise.reject(err instanceof Error ? err : new Error(String(err)))
    }

    const rawSocket = this.tcpSocket
    if (rawSocket === undefined) {
      return Promise.reject(
        new NatsConnectionError(ERR_TLS, 'TLS upgrade requested on an already-TLS or closed socket'),
      )
    }
    rawSocket.pause()
    this.detachListeners()

    return new Promise<void>((resolve, reject) => {
      let settled = false
      const tlsSock = tlsConnect({
        socket: rawSocket,
        ca: resolved.ca,
        cert: resolved.cert,
        key: resolved.key,
        servername: resolved.servername,
        rejectUnauthorized: resolved.rejectUnauthorized,
        ...(resolved.checkServerIdentity !== undefined
          ? { checkServerIdentity: resolved.checkServerIdentity }
          : {}),
      })

      const cleanup = (): void => {
        clearTimeout(timer)
        tlsSock.removeListener('secureConnect', onSecure)
        tlsSock.removeListener('error', onErr)
        tlsSock.removeListener('close', onEarlyClose)
      }

      const timer = setTimeout(() => {
        if (settled) return
        settled = true
        cleanup()
        tlsSock.destroy()
        reject(
          new NatsTimeoutError(
            ERR_CONNECT_TIMEOUT,
            `TLS upgrade handshake with ${host} timed out after ${connectTimeoutMs}ms`,
          ),
        )
      }, connectTimeoutMs)

      const onSecure = (): void => {
        if (settled) return
        settled = true
        cleanup()
        this.tcpSocket = undefined
        this.tlsSocket = tlsSock
        this.attachListeners()
        tlsSock.resume()
        resolve()
      }

      const onErr = (err: Error): void => {
        if (settled) return
        settled = true
        cleanup()
        tlsSock.destroy()
        reject(new NatsConnectionError(ERR_TLS, `TLS handshake failed: ${err.message}`, { cause: err }))
      }

      const onEarlyClose = (): void => {
        if (settled) return
        settled = true
        cleanup()
        reject(new NatsConnectionError(ERR_TLS, 'Socket closed during TLS handshake'))
      }

      tlsSock.once('secureConnect', onSecure)
      tlsSock.once('error', onErr)
      tlsSock.once('close', onEarlyClose)
    })
  }
}

export function createDefaultTransport(
  url: ParsedServerUrl,
  tlsConfig: NatsTlsConfig,
  connectTimeoutMs: number,
): Promise<NatsTransport> {
  if (tlsConfig.mode === 'tls-first') {
    let resolved: ResolvedTlsOptions
    try {
      resolved = resolveTlsOptions(tlsConfig, url.host)
    } catch (err) {
      return Promise.reject(err instanceof Error ? err : new Error(String(err)))
    }

    return new Promise<NatsTransport>((resolve, reject) => {
      let settled = false
      const sock = tlsConnect({
        host: url.host,
        port: url.port,
        ca: resolved.ca,
        cert: resolved.cert,
        key: resolved.key,
        servername: resolved.servername,
        rejectUnauthorized: resolved.rejectUnauthorized,
        ...(resolved.checkServerIdentity !== undefined
          ? { checkServerIdentity: resolved.checkServerIdentity }
          : {}),
      })

      const timer = setTimeout(() => {
        if (settled) return
        settled = true
        cleanup()
        sock.destroy()
        reject(
          new NatsTimeoutError(
            ERR_CONNECT_TIMEOUT,
            `TLS connect to ${url.host}:${url.port} timed out after ${connectTimeoutMs}ms`,
          ),
        )
      }, connectTimeoutMs)

      const cleanup = (): void => {
        clearTimeout(timer)
        sock.removeListener('secureConnect', onSecure)
        sock.removeListener('error', onErr)
        sock.removeListener('close', onClose)
      }

      const onSecure = (): void => {
        if (settled) return
        settled = true
        cleanup()
        sock.setNoDelay(true)
        resolve(new TcpTlsTransport(undefined, sock))
      }

      const onErr = (err: Error): void => {
        if (settled) return
        settled = true
        cleanup()
        sock.destroy()
        reject(
          new NatsConnectionError(
            ERR_TLS,
            `TLS connect to ${url.host}:${url.port} failed: ${err.message}`,
            { cause: err },
          ),
        )
      }

      const onClose = (): void => {
        if (settled) return
        settled = true
        cleanup()
        reject(
          new NatsConnectionError(
            ERR_TLS,
            `TLS socket closed during connect to ${url.host}:${url.port}`,
          ),
        )
      }

      sock.once('secureConnect', onSecure)
      sock.once('error', onErr)
      sock.once('close', onClose)
    })
  }

  return new Promise<NatsTransport>((resolve, reject) => {
    let settled = false
    const sock = netConnect({ host: url.host, port: url.port })

    const timer = setTimeout(() => {
      if (settled) return
      settled = true
      cleanup()
      sock.destroy()
      reject(
        new NatsTimeoutError(
          ERR_CONNECT_TIMEOUT,
          `TCP connect to ${url.host}:${url.port} timed out after ${connectTimeoutMs}ms`,
        ),
      )
    }, connectTimeoutMs)

    const cleanup = (): void => {
      clearTimeout(timer)
      sock.removeListener('connect', onConnect)
      sock.removeListener('error', onErr)
      sock.removeListener('close', onClose)
    }

    const onConnect = (): void => {
      if (settled) return
      settled = true
      cleanup()
      sock.setNoDelay(true)
      resolve(new TcpTlsTransport(sock))
    }

    const onErr = (err: Error): void => {
      if (settled) return
      settled = true
      cleanup()
      sock.destroy()
      reject(
        new NatsConnectionError(
          ERR_CONNECT_FAILED,
          `TCP connect to ${url.host}:${url.port} failed: ${err.message}`,
          { cause: err },
        ),
      )
    }

    const onClose = (): void => {
      if (settled) return
      settled = true
      cleanup()
      reject(
        new NatsConnectionError(
          ERR_CONNECT_FAILED,
          `TCP socket closed during connect to ${url.host}:${url.port}`,
        ),
      )
    }

    sock.once('connect', onConnect)
    sock.once('error', onErr)
    sock.once('close', onClose)
  })
}
