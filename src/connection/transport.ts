import { connect as netConnect, type Socket } from '#net'
import { connect as tlsConnect, type TLSSocket } from '#tls'
import type { NatsTlsConfig, NatsTransport, ParsedServerUrl } from '../config.ts'
import {
  ERR_CONNECT_FAILED,
  ERR_CONNECT_TIMEOUT,
  ERR_TLS,
  NatsConnectionError,
  NatsTimeoutError,
} from '../errors.ts'

type ActiveSocket = Socket | TLSSocket

export class TcpTlsTransport implements NatsTransport {
  private socket: ActiveSocket
  private readonly encoder: InstanceType<typeof TextEncoder>
  private dataHandler: ((chunk: Uint8Array) => void) | undefined
  private closeHandler: ((hadError: boolean) => void) | undefined
  private errorHandler: ((err: Error) => void) | undefined
  private boundData: ((chunk: Uint8Array | string) => void) | undefined
  private boundClose: ((hadError: boolean) => void) | undefined
  private boundError: ((err: Error) => void) | undefined

  constructor(socket: ActiveSocket) {
    this.socket = socket
    this.encoder = new TextEncoder()
    this.dataHandler = undefined
    this.closeHandler = undefined
    this.errorHandler = undefined
    this.boundData = undefined
    this.boundClose = undefined
    this.boundError = undefined
    this.attachListeners(socket)
  }

  private attachListeners(sock: ActiveSocket): void {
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
        this.errorHandler(err)
      }
    }
    this.boundData = onData
    this.boundClose = onClose
    this.boundError = onError
    sock.on('data', onData)
    sock.on('close', onClose)
    sock.on('error', onError)
  }

  private detachListeners(sock: ActiveSocket): void {
    if (this.boundData !== undefined) {
      sock.removeListener('data', this.boundData)
      this.boundData = undefined
    }
    if (this.boundClose !== undefined) {
      sock.removeListener('close', this.boundClose)
      this.boundClose = undefined
    }
    if (this.boundError !== undefined) {
      sock.removeListener('error', this.boundError)
      this.boundError = undefined
    }
  }

  write(chunk: Uint8Array, cb?: (err?: Error | null) => void): boolean {
    if (cb !== undefined) {
      return this.socket.write(chunk, cb)
    }
    return this.socket.write(chunk)
  }

  cork(): void {
    this.socket.cork()
  }

  uncork(): void {
    this.socket.uncork()
  }

  end(cb?: () => void): void {
    if (cb !== undefined) {
      this.socket.end(cb)
    } else {
      this.socket.end()
    }
  }

  destroy(err?: Error): void {
    this.socket.destroy(err)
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

  upgradeTls(tlsConfig: NatsTlsConfig, host: string): Promise<void> {
    if (tlsConfig.mode === 'off') {
      return Promise.reject(
        new NatsConnectionError(ERR_TLS, 'TLS upgrade requested while TLS mode is "off"'),
      )
    }
    const rawSocket = this.socket
    rawSocket.pause()
    this.detachListeners(rawSocket)

    return new Promise<void>((resolve, reject) => {
      let settled = false
      const tlsSock = tlsConnect({
        socket: rawSocket,
        ca: tlsConfig.ca,
        cert: tlsConfig.cert,
        key: tlsConfig.key,
        servername: tlsConfig.servername ?? host,
        rejectUnauthorized: tlsConfig.rejectUnauthorized ?? true,
      })

      const onSecure = (): void => {
        if (settled) return
        settled = true
        tlsSock.removeListener('error', onErr)
        tlsSock.removeListener('close', onEarlyClose)
        this.socket = tlsSock
        this.attachListeners(tlsSock)
        tlsSock.resume()
        resolve()
      }

      const onErr = (err: Error): void => {
        if (settled) return
        settled = true
        tlsSock.removeListener('secureConnect', onSecure)
        tlsSock.removeListener('close', onEarlyClose)
        tlsSock.destroy()
        reject(new NatsConnectionError(ERR_TLS, `TLS handshake failed: ${err.message}`, { cause: err }))
      }

      const onEarlyClose = (): void => {
        if (settled) return
        settled = true
        tlsSock.removeListener('secureConnect', onSecure)
        tlsSock.removeListener('error', onErr)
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
    return new Promise<NatsTransport>((resolve, reject) => {
      let settled = false
      const sock = tlsConnect({
        host: url.host,
        port: url.port,
        ca: tlsConfig.ca,
        cert: tlsConfig.cert,
        key: tlsConfig.key,
        servername: tlsConfig.servername ?? url.host,
        rejectUnauthorized: tlsConfig.rejectUnauthorized ?? true,
      })

      const timer = setTimeout(() => {
        if (settled) return
        settled = true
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
        resolve(new TcpTlsTransport(sock))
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
