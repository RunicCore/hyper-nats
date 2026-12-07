import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { join } from 'node:path'
import { describe, it } from 'node:test'
import {
  connect,
  encodeSeed,
  ERR_AUTH_FAILED,
  ERR_CONNECT_FAILED,
  ERR_SERVER_ERR,
  ERR_TLS,
  NatsConnectionError,
  NatsProtocolError,
  PREFIX_BYTE_USER,
} from '../../src/index.ts'

const LIVE = process.env.NATS_CONFORMANCE_LIVE === '1'
const CERT_DIR = process.env.NATS_CONFORMANCE_CERT_DIR ?? ''
const NKEY_SEED = process.env.NATS_CONFORMANCE_NKEY_SEED ?? ''
const CREDS_FILE = process.env.NATS_CONFORMANCE_CREDS_FILE ?? ''

function readCert(name: string): string {
  return readFileSync(join(CERT_DIR, name), 'utf8')
}

describe('Live TLS & Auth Conformance Matrix', { skip: !LIVE }, () => {
  it('STARTTLS succeeds with verification: full + trusted CA', async () => {
    const ca = readCert('ca.crt')
    await using nc = await connect({
      servers: ['nats://localhost:14401'],
      tls: { mode: 'starttls', verification: 'full', ca },
      reconnect: false,
    })
    await nc.flush()
    assert.equal(nc.isConnected(), true)
  })

  it('tls-first succeeds with verification: full + trusted CA', async () => {
    const ca = readCert('ca.crt')
    await using nc = await connect({
      servers: ['tls://localhost:14402'],
      tls: { mode: 'tls-first', verification: 'full', ca },
      reconnect: false,
    })
    await nc.flush()
    assert.equal(nc.isConnected(), true)
  })

  it('mTLS succeeds with client cert/key and fails without client cert', async () => {
    const ca = readCert('ca.crt')
    const cert = readCert('client.crt')
    const key = readCert('client.key')

    await using nc = await connect({
      servers: ['nats://localhost:14403'],
      tls: { mode: 'starttls', verification: 'full', ca, cert, key },
      reconnect: false,
    })
    await nc.flush()
    assert.equal(nc.isConnected(), true)

    await assert.rejects(
      () =>
        connect({
          servers: ['nats://localhost:14403'],
          tls: { mode: 'starttls', verification: 'full', ca },
          reconnect: false,
          connectTimeoutMs: 3_000,
        }),
      (err: unknown) =>
        err instanceof NatsConnectionError &&
        (err.code === ERR_TLS || err.code === ERR_CONNECT_FAILED),
    )
  })

  it('Untrusted CA server fails under verification: full and succeeds under verification: insecure', async () => {
    const ca = readCert('ca.crt')
    await assert.rejects(
      () =>
        connect({
          servers: ['nats://localhost:14404'],
          tls: { mode: 'starttls', verification: 'full', ca },
          reconnect: false,
          connectTimeoutMs: 3_000,
        }),
      (err: unknown) =>
        err instanceof NatsConnectionError &&
        (err.code === ERR_TLS || err.code === ERR_CONNECT_FAILED),
    )

    await using nc = await connect({
      servers: ['nats://localhost:14404'],
      tls: { mode: 'starttls', verification: 'insecure' },
      reconnect: false,
    })
    await nc.flush()
    assert.equal(nc.isConnected(), true)
  })

  it('Wrong-host cert fails under verification: full and succeeds under verification: ca', async () => {
    const ca = readCert('ca.crt')
    await assert.rejects(
      () =>
        connect({
          servers: ['nats://localhost:14405'],
          tls: { mode: 'starttls', verification: 'full', ca },
          reconnect: false,
          connectTimeoutMs: 3_000,
        }),
      (err: unknown) =>
        err instanceof NatsConnectionError &&
        (err.code === ERR_TLS || err.code === ERR_CONNECT_FAILED),
    )

    await using nc = await connect({
      servers: ['nats://localhost:14405'],
      tls: { mode: 'starttls', verification: 'ca', ca },
      reconnect: false,
    })
    await nc.flush()
    assert.equal(nc.isConnected(), true)
  })

  it('User/pass auth succeeds with valid credentials and rejects wrong password', async () => {
    await using nc = await connect({
      servers: ['nats://127.0.0.1:14406'],
      auth: { kind: 'userpass', user: 'alice', pass: 's3cr3t-password' },
      reconnect: false,
    })
    await nc.flush()
    assert.equal(nc.isConnected(), true)

    await assert.rejects(
      () =>
        connect({
          servers: ['nats://127.0.0.1:14406'],
          auth: { kind: 'userpass', user: 'alice', pass: 'wrong-pass' },
          reconnect: false,
          connectTimeoutMs: 3_000,
        }),
      (err: unknown) =>
        (err instanceof NatsConnectionError &&
          (err.code === ERR_AUTH_FAILED || err.code === ERR_CONNECT_FAILED)) ||
        (err instanceof NatsProtocolError && err.code === ERR_SERVER_ERR),
    )
  })

  it('Token auth succeeds with valid token and rejects wrong token', async () => {
    await using nc = await connect({
      servers: ['nats://127.0.0.1:14407'],
      auth: { kind: 'token', token: 'tok-hyper-nats-2026' },
      reconnect: false,
    })
    await nc.flush()
    assert.equal(nc.isConnected(), true)

    await assert.rejects(
      () =>
        connect({
          servers: ['nats://127.0.0.1:14407'],
          auth: { kind: 'token', token: 'wrong-token' },
          reconnect: false,
          connectTimeoutMs: 3_000,
        }),
      (err: unknown) =>
        (err instanceof NatsConnectionError &&
          (err.code === ERR_AUTH_FAILED || err.code === ERR_CONNECT_FAILED)) ||
        (err instanceof NatsProtocolError && err.code === ERR_SERVER_ERR),
    )
  })

  it('NKey auth succeeds with valid user seed and rejects wrong seed', async () => {
    await using nc = await connect({
      servers: ['nats://127.0.0.1:14408'],
      auth: { kind: 'nkey', seed: NKEY_SEED },
      reconnect: false,
    })
    await nc.flush()
    assert.equal(nc.isConnected(), true)

    const wrongSeed = encodeSeed(PREFIX_BYTE_USER, new Uint8Array(32).fill(7))
    await assert.rejects(
      () =>
        connect({
          servers: ['nats://127.0.0.1:14408'],
          auth: { kind: 'nkey', seed: wrongSeed },
          reconnect: false,
          connectTimeoutMs: 3_000,
        }),
      (err: unknown) =>
        (err instanceof NatsConnectionError &&
          (err.code === ERR_AUTH_FAILED || err.code === ERR_CONNECT_FAILED)) ||
        (err instanceof NatsProtocolError && err.code === ERR_SERVER_ERR),
    )
  })

  it('JWT/creds auth succeeds with valid .creds and rejects tampered creds', async () => {
    const creds = readFileSync(CREDS_FILE, 'utf8')
    await using nc = await connect({
      servers: ['nats://127.0.0.1:14409'],
      auth: { kind: 'creds', creds },
      reconnect: false,
    })
    await nc.flush()
    assert.equal(nc.isConnected(), true)

    const wrongSeed = encodeSeed(PREFIX_BYTE_USER, new Uint8Array(32).fill(9))
    const seedMarker = '-----BEGIN USER NKEY SEED-----\n'
    const seedStart = creds.indexOf(seedMarker)
    const seedLineEnd = seedStart >= 0 ? creds.indexOf('\n', seedStart + seedMarker.length) : -1
    const badCreds =
      seedStart >= 0 && seedLineEnd > seedStart
        ? creds.slice(0, seedStart + seedMarker.length) + wrongSeed + creds.slice(seedLineEnd)
        : creds
    await assert.rejects(
      () =>
        connect({
          servers: ['nats://127.0.0.1:14409'],
          auth: { kind: 'creds', creds: badCreds },
          reconnect: false,
          connectTimeoutMs: 3_000,
        }),
      (err: unknown) =>
        (err instanceof NatsConnectionError &&
          (err.code === ERR_AUTH_FAILED || err.code === ERR_CONNECT_FAILED)) ||
        (err instanceof NatsProtocolError && err.code === ERR_SERVER_ERR),
    )
  })
})
