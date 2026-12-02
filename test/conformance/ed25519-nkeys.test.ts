import assert from 'node:assert/strict'
import { describe, it } from 'node:test'
import {
  decodePublicKey,
  decodeSeed,
  ed25519PublicKeyFromSeed,
  ed25519Sign,
  ed25519Verify,
  encodeSeed,
  ERR_AUTH_FAILED,
  ERR_INVALID_NKEY,
  NatsConnectionError,
  NatsProtocolError,
  NKeyPair,
  parseCreds,
  PREFIX_BYTE_ACCOUNT,
  PREFIX_BYTE_CLUSTER,
  PREFIX_BYTE_OPERATOR,
  PREFIX_BYTE_SERVER,
  PREFIX_BYTE_USER,
} from '../../src/index.ts'

function hexToBytes(hex: string): Uint8Array {
  const out = new Uint8Array(hex.length / 2)
  for (let i = 0; i < out.length; i++) {
    out[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16)
  }
  return out
}

function bytesToHex(bytes: Uint8Array): string {
  let out = ''
  for (let i = 0; i < bytes.length; i++) {
    out += (bytes[i] ?? 0).toString(16).padStart(2, '0')
  }
  return out
}

describe('RFC 8032 Ed25519 Conformance Vectors', () => {
  it('matches RFC 8032 §7.1 Test Vector 1 (empty message)', () => {
    const seed = hexToBytes('9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60')
    const expectedPub = 'd75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a'
    const expectedSig =
      'e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155' +
      '5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b'
    const msg = new Uint8Array(0)

    const pub = ed25519PublicKeyFromSeed(seed)
    assert.equal(bytesToHex(pub), expectedPub)

    const sig = ed25519Sign(seed, msg)
    assert.equal(bytesToHex(sig), expectedSig)
    assert.equal(ed25519Verify(sig, msg, pub), true)

    // Tampered signature must fail verification
    const badSig = sig.slice()
    badSig[0] = (badSig[0] ?? 0) ^ 0xff
    assert.equal(ed25519Verify(badSig, msg, pub), false)
  })

  it('matches RFC 8032 §7.1 Test Vector 2 (1-byte message 0x72)', () => {
    const seed = hexToBytes('4ccd089b28ff96da9db6c346ec114e0f5b8a319f35aba624da8cf6ed4fb8a6fb')
    const expectedPub = '3d4017c3e843895a92b70aa74d1b7ebc9c982ccf2ec4968cc0cd55f12af4660c'
    const expectedSig =
      '92a009a9f0d4cab8720e820b5f642540a2b27b5416503f8fb3762223ebdb69da' +
      '085ac1e43e15996e458f3613d0f11d8c387b2eaeb4302aeeb00d291612bb0c00'
    const msg = hexToBytes('72')

    const pub = ed25519PublicKeyFromSeed(seed)
    assert.equal(bytesToHex(pub), expectedPub)

    const sig = ed25519Sign(seed, msg)
    assert.equal(bytesToHex(sig), expectedSig)
    assert.equal(ed25519Verify(sig, msg, pub), true)
  })

  it('matches RFC 8032 §7.1 Test Vector 3 (2-byte message 0xaf82)', () => {
    const seed = hexToBytes('c5aa8df43f9f837bedb7442f31dcb7b166d38535076f094b85ce3a2e0b4458f7')
    const expectedPub = 'fc51cd8e6218a1a38da47ed00230f0580816ed13ba3303ac5deb911548908025'
    const expectedSig =
      '6291d657deec24024827e69c3abe01a30ce548a284743a445e3680d7db5ac3ac' +
      '18ff9b538d16f290ae67f760984dc6594a7c15e9716ed28dc027beceea1ec40a'
    const msg = hexToBytes('af82')

    const pub = ed25519PublicKeyFromSeed(seed)
    assert.equal(bytesToHex(pub), expectedPub)

    const sig = ed25519Sign(seed, msg)
    assert.equal(bytesToHex(sig), expectedSig)
    assert.equal(ed25519Verify(sig, msg, pub), true)
  })
})

describe('NKeys Base32, CRC16-XMODEM & .creds Conformance', () => {
  it('encodes/decodes all NKey role prefixes and rejects CRC corruption', () => {
    const raw = hexToBytes('9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60')
    const roles: readonly [number, string][] = [
      [PREFIX_BYTE_USER, 'U'],
      [PREFIX_BYTE_ACCOUNT, 'A'],
      [PREFIX_BYTE_OPERATOR, 'O'],
      [PREFIX_BYTE_SERVER, 'N'],
      [PREFIX_BYTE_CLUSTER, 'C'],
    ]

    for (let i = 0; i < roles.length; i++) {
      const pair = roles[i]
      if (pair === undefined) continue
      const [prefix, letter] = pair
      const seedStr = encodeSeed(prefix, raw)
      assert.equal(seedStr.startsWith(`S${letter}`), true)

      const decoded = decodeSeed(seedStr)
      assert.equal(decoded.prefix, prefix)
      assert.deepEqual(decoded.rawSeed, raw)

      const kp = NKeyPair.fromSeed(seedStr)
      const pubStr = kp.getPublicKey()
      assert.equal(pubStr.startsWith(letter), true)
      const decodedPub = decodePublicKey(pubStr)
      assert.equal(decodedPub.prefix, prefix)

      const nonce = 'random-server-nonce-123'
      const sigB64 = kp.signNonceBase64Url(nonce)
      assert.equal(sigB64.includes('='), false)
      const sigBytes = kp.sign(new TextEncoder().encode(nonce))
      assert.equal(kp.verify(new TextEncoder().encode(nonce), sigBytes), true)
      kp.clear()

      // Corrupt a CRC data character (second-to-last char; last Base32 char of 36 bytes has 2 unused padding bits)
      const secondLast = seedStr.charAt(seedStr.length - 2)
      const corrupted = seedStr.slice(0, -2) + (secondLast === 'A' ? 'B' : 'A') + seedStr.slice(-1)
      assert.throws(
        () => decodeSeed(corrupted),
        (err: unknown) => err instanceof NatsProtocolError && err.code === ERR_INVALID_NKEY,
      )
    }
  })

  it('parses both 5-dash and 6-dash .creds fence formats', () => {
    const creds5 = [
      '-----BEGIN NATS USER JWT-----',
      'eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.payload.sig',
      '-----END NATS USER JWT-----',
      '',
      '-----BEGIN USER NKEY SEED-----',
      'SUAIBDPBAUTWCWLCDIO63H2Z67C3Y4V6X6S6T6U6V6W6X6Y6Z234567A',
      '-----END USER NKEY SEED-----',
    ].join('\n')
    const p5 = parseCreds(creds5)
    assert.equal(p5.jwt, 'eyJ0eXAiOiJKV1QiLCJhbGciOiJlZDI1NTE5LW5rZXkifQ.payload.sig')
    assert.equal(p5.seed, 'SUAIBDPBAUTWCWLCDIO63H2Z67C3Y4V6X6S6T6U6V6W6X6Y6Z234567A')

    const creds6 = [
      '-----BEGIN NATS USER JWT-----',
      'jwt-token-6-dash',
      '------END NATS USER JWT------',
      '************************* IMPORTANT *************************',
      '-----BEGIN USER NKEY SEED-----',
      'SU_SEED_6_DASH',
      '------END USER NKEY SEED------',
    ].join('\n')
    const p6 = parseCreds(creds6)
    assert.equal(p6.jwt, 'jwt-token-6-dash')
    assert.equal(p6.seed, 'SU_SEED_6_DASH')

    assert.throws(
      () => parseCreds('-----BEGIN NATS USER JWT-----\nonly-jwt\n-----END NATS USER JWT-----'),
      (err: unknown) => err instanceof NatsConnectionError && err.code === ERR_AUTH_FAILED,
    )
  })
})
