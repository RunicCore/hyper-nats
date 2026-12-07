import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { createServer as createNetServer, type AddressInfo, type Socket } from 'node:net'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { createServer as createTlsServer, TLSSocket } from 'node:tls'
import { after, before, describe, it } from 'node:test'
import {
  connect,
  ERR_CONNECT_TIMEOUT,
  ERR_TLS,
  NatsConnectionError,
  NatsTimeoutError,
} from '../../src/index.ts'

interface TestCertBundle {
  readonly dir: string
  readonly caCert: string
  readonly serverCert: string
  readonly serverKey: string
}

function generateTestCerts(): TestCertBundle {
  const dir = mkdtempSync(join(tmpdir(), 'hyper-nats-tls-'))
  const caKeyPath = join(dir, 'ca.key')
  const caCertPath = join(dir, 'ca.crt')
  const srvKeyPath = join(dir, 'server.key')
  const srvCsrPath = join(dir, 'server.csr')
  const srvCertPath = join(dir, 'server.crt')
  const extPath = join(dir, 'san.ext')

  writeFileSync(
    extPath,
    'subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n',
    'utf8',
  )

  execFileSync('openssl', [
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-nodes',
    '-keyout',
    caKeyPath,
    '-out',
    caCertPath,
    '-days',
    '2',
    '-subj',
    '/CN=hyper-nats-test-ca',
  ], { stdio: 'ignore' })

  execFileSync('openssl', [
    'req',
    '-newkey',
    'rsa:2048',
    '-nodes',
    '-keyout',
    srvKeyPath,
    '-out',
    srvCsrPath,
    '-subj',
    '/CN=localhost',
  ], { stdio: 'ignore' })

  execFileSync('openssl', [
    'x509',
    '-req',
    '-in',
    srvCsrPath,
    '-CA',
    caCertPath,
    '-CAkey',
    caKeyPath,
    '-CAcreateserial',
    '-out',
    srvCertPath,
    '-days',
    '2',
    '-extfile',
    extPath,
  ], { stdio: 'ignore' })

  return {
    dir,
    caCert: readFileSync(caCertPath, 'utf8'),
    serverCert: readFileSync(srvCertPath, 'utf8'),
    serverKey: readFileSync(srvKeyPath, 'utf8'),
  }
}

function attachMinimalNatsServer(sock: Socket | TLSSocket, infoExtra: Record<string, unknown> = {}): void {
  const info = {
    server_id: 'LOOPBACK_TEST',
    version: '2.11.0-loopback',
    max_payload: 1_048_576,
    headers: true,
    proto: 1,
    ...infoExtra,
  }
  sock.write(`INFO ${JSON.stringify(info)}\r\n`)

  let buf = ''
  sock.on('data', (chunk: Buffer | string) => {
    buf += typeof chunk === 'string' ? chunk : chunk.toString('utf8')
    while (true) {
      const idx = buf.indexOf('\r\n')
      if (idx === -1) break
      const line = buf.slice(0, idx)
      buf = buf.slice(idx + 2)
      const upper = line.toUpperCase()
      if (upper.startsWith('PING')) {
        sock.write('PONG\r\n')
      }
    }
  })
}

function getPort(addr: string | AddressInfo | null): number {
  if (addr === null || typeof addr === 'string') {
    throw new Error('Expected AddressInfo from loopback server')
  }
  return addr.port
}

describe('Real loopback TCP & TLS transport tests', () => {
  let certs: TestCertBundle

  before(() => {
    certs = generateTestCerts()
  })

  after(() => {
    rmSync(certs.dir, { recursive: true, force: true })
  })

  it('connects and flushes over real loopback plaintext TCP', async () => {
    const server = createNetServer((sock) => {
      attachMinimalNatsServer(sock)
    })
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const port = getPort(server.address())

    try {
      await using nc = await connect({
        servers: [`nats://127.0.0.1:${port}`],
        reconnect: false,
      })
      assert.equal(nc.isConnected(), true)
      await nc.flush()
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }
  })

  it('supports tls-first verification modes (full, ca, insecure) and omits IP-literal SNI without DEP0123', async () => {
    const server = createTlsServer(
      { cert: certs.serverCert, key: certs.serverKey },
      (tlsSock) => {
        attachMinimalNatsServer(tlsSock, { tls_required: true })
      },
    )
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve))
    const port = getPort(server.address())

    const warnings: string[] = []
    const onWarning = (w: Error): void => {
      warnings.push(w.message)
    }
    process.on('warning', onWarning)

    try {
      // 1. verification: 'full' with valid CA + IP literal 127.0.0.1 (no DEP0123 warning)
      await using ncIp = await connect({
        servers: [`tls://127.0.0.1:${port}`],
        tls: { mode: 'tls-first', ca: certs.caCert, verification: 'full' },
        reconnect: false,
      })
      await ncIp.flush()

      // 2. verification: 'full' with mismatched servername fails with ERR_TLS (1003)
      await assert.rejects(
        () =>
          connect({
            servers: [`tls://127.0.0.1:${port}`],
            tls: {
              mode: 'tls-first',
              ca: certs.caCert,
              servername: 'wrong.example',
              verification: 'full',
            },
            reconnect: false,
          }),
        (err: unknown) => err instanceof NatsConnectionError && err.code === ERR_TLS,
      )

      // 3. verification: 'ca' with mismatched servername succeeds (CA verified, hostname skipped)
      await using ncCa = await connect({
        servers: [`tls://127.0.0.1:${port}`],
        tls: {
          mode: 'tls-first',
          ca: certs.caCert,
          servername: 'wrong.example',
          verification: 'ca',
        },
        reconnect: false,
      })
      await ncCa.flush()

      // 4. verification: 'insecure' without CA succeeds
      await using ncInsecure = await connect({
        servers: [`tls://127.0.0.1:${port}`],
        tls: { mode: 'tls-first', verification: 'insecure' },
        reconnect: false,
      })
      await ncInsecure.flush()

      const hasDep0123 = warnings.some((w) => w.includes('DEP0123') || w.includes('IP address'))
      assert.equal(hasDep0123, false)
    } finally {
      process.removeListener('warning', onWarning)
      await new Promise<void>((resolve) => server.close(() => resolve()))
    }
  })

  it('supports STARTTLS upgrade and enforces connectTimeoutMs (3001) on stalled TLS upgrade', async () => {
    // 1. Working STARTTLS server
    const starttlsServer = createNetServer((rawSock) => {
      const info = {
        server_id: 'STARTTLS_TEST',
        version: '2.11.0-starttls',
        max_payload: 1_048_576,
        headers: true,
        proto: 1,
        tls_required: true,
      }
      rawSock.write(`INFO ${JSON.stringify(info)}\r\n`, () => {
        const tlsSock = new TLSSocket(rawSock, {
          isServer: true,
          cert: certs.serverCert,
          key: certs.serverKey,
        })
        let buf = ''
        tlsSock.on('data', (chunk: Buffer | string) => {
          buf += typeof chunk === 'string' ? chunk : chunk.toString('utf8')
          while (true) {
            const idx = buf.indexOf('\r\n')
            if (idx === -1) break
            const line = buf.slice(0, idx)
            buf = buf.slice(idx + 2)
            if (line.toUpperCase().startsWith('PING')) {
              tlsSock.write('PONG\r\n')
            }
          }
        })
      })
    })
    await new Promise<void>((resolve) => starttlsServer.listen(0, '127.0.0.1', resolve))
    const starttlsPort = getPort(starttlsServer.address())

    // 2. Stalled STARTTLS server (sends INFO tls_required:true then never completes TLS handshake)
    const stalledSockets: Socket[] = []
    const stalledServer = createNetServer((rawSock) => {
      stalledSockets.push(rawSock)
      const info = {
        server_id: 'STALLED_STARTTLS',
        version: '2.11.0-stalled',
        max_payload: 1_048_576,
        tls_required: true,
      }
      rawSock.write(`INFO ${JSON.stringify(info)}\r\n`)
    })
    await new Promise<void>((resolve) => stalledServer.listen(0, '127.0.0.1', resolve))
    const stalledPort = getPort(stalledServer.address())

    try {
      await using nc = await connect({
        servers: [`tls://127.0.0.1:${starttlsPort}`],
        tls: { mode: 'starttls', ca: certs.caCert, verification: 'full' },
        reconnect: false,
      })
      assert.equal(nc.isConnected(), true)
      await nc.flush()

      await assert.rejects(
        () =>
          connect({
            servers: [`tls://127.0.0.1:${stalledPort}`],
            tls: { mode: 'starttls', ca: certs.caCert, verification: 'full' },
            connectTimeoutMs: 60,
            reconnect: false,
          }),
        (err: unknown) => err instanceof NatsTimeoutError && err.code === ERR_CONNECT_TIMEOUT,
      )
    } finally {
      for (const s of stalledSockets) s.destroy()
      await new Promise<void>((resolve) => starttlsServer.close(() => resolve()))
      await new Promise<void>((resolve) => stalledServer.close(() => resolve()))
    }
  })
})
