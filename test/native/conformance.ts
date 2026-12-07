import { U8x16 } from '#simd'
import { exit } from '@hyperts/sys/process'
import {
  decodeHeaders,
  decodeSeed,
  ed25519PublicKeyFromSeed,
  ed25519Sign,
  ed25519Verify,
  encodeSeed,
  headers,
  NatsParser,
  NKeyPair,
  Nuid,
  parseCreds,
  PREFIX_BYTE_USER,
  WireEncoder,
} from '../../src/index.ts'

function check(cond: boolean, message: string): void {
  if (!cond) {
    console.error(`CONFORMANCE FAILURE: ${message}`)
    exit(1)
  }
}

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

function main(): void {
  const encoder = new TextEncoder()
  const decoder = new TextDecoder('utf-8', { fatal: false, ignoreBOM: false })

  // 1. #simd U8x16.findByte
  const simdBuf = new Uint8Array([1, 2, 13, 10, 65, 66, 13, 10])
  check(U8x16.findByte(simdBuf, 0, 13) === 2, 'U8x16.findByte first CR')
  check(U8x16.findByte(simdBuf, 3, 13) === 6, 'U8x16.findByte second CR')
  check(U8x16.findByte(simdBuf, 0, 99) === -1, 'U8x16.findByte absent')

  // 2. MsgHeaders + decodeHeaders
  const h = headers(200, 'OK')
  h.set('Nats-Msg-Id', 'msg-native-1')
  h.append('X-Tag', 'one')
  h.append('x-tag', 'two')
  const hBytes = h.encode()
  const hDecoded = decodeHeaders(hBytes, 0, hBytes.length, decoder)
  check(hDecoded.status === 200, 'headers status')
  check(hDecoded.get('nats-msg-id') === 'msg-native-1', 'headers case-insensitive get')
  check(hDecoded.values('X-TAG').length === 2, 'headers multi-value')

  // 3. WireEncoder
  const wireEnc = new WireEncoder(64)
  const utf8Payload = wireEnc.encodeUtf8('hello 🚀')
  check(utf8Payload.length === 10, 'WireEncoder UTF-8 byte length')
  const pubFrame = decoder.decode(wireEnc.encodePub('demo.subj', utf8Payload, '_INBOX.1'))
  check(pubFrame === 'PUB demo.subj _INBOX.1 10\r\nhello 🚀\r\n', 'WireEncoder PUB frame')
  const hpubRes = wireEnc.encodeHpub('demo.hdr', h, utf8Payload)
  check(hpubRes.wirePayloadBytes === hBytes.length + utf8Payload.length, 'WireEncoder HPUB length')

  // 4. NatsParser with 1-byte fragmentation
  const events: string[] = []
  const parser = new NatsParser({
    onInfo: () => events.push('INFO'),
    onMsg: (subj, _sid, _reply, data, hdrs) => {
      events.push(`MSG:${subj}:${decoder.decode(data)}:${hdrs?.get('nats-msg-id') ?? ''}`)
    },
    onPing: () => events.push('PING'),
    onPong: () => events.push('PONG'),
    onOk: () => events.push('+OK'),
    onErr: (msg) => events.push(`-ERR:${msg}`),
  })
  const hStr = decoder.decode(hBytes)
  const stream = encoder.encode(
    `INFO {"server_id":"N1","version":"2.11.0","max_payload":1048576}\r\n` +
      `PING\r\n` +
      `MSG a.b 1 2\r\nhi\r\n` +
      `HMSG c.d 2 ${hBytes.length} ${hBytes.length + 2}\r\n${hStr}ok\r\n`,
  )
  for (let i = 0; i < stream.length; i++) {
    parser.feed(stream.subarray(i, i + 1))
  }
  check(events.length === 4, 'parser event count')
  check(events[0] === 'INFO', 'parser INFO')
  check(events[1] === 'PING', 'parser PING')
  check(events[2] === 'MSG:a.b:hi:', 'parser MSG')
  check(events[3] === 'MSG:c.d:ok:msg-native-1', 'parser HMSG')

  // 5. NUID
  const nuid = new Nuid()
  const seen = new Set<string>()
  for (let i = 0; i < 500; i++) {
    const id = nuid.next()
    check(id.length === 22, 'NUID length')
    check(!seen.has(id), 'NUID uniqueness')
    seen.add(id)
  }

  // 6. RFC 8032 Ed25519 + NKeys + .creds
  const seed = hexToBytes('9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60')
  const expectedPub = 'd75a980182b10ab7d54bfed3c964073a0ee172f3daa62325af021a68f707511a'
  const expectedSig =
    'e5564300c360ac729086e2cc806e828a84877f1eb8e5d974d873e06522490155' +
    '5fb8821590a33bacc61e39701cf9b46bd25bf5f0595bbe24655141438e7a100b'
  const pub = ed25519PublicKeyFromSeed(seed)
  check(bytesToHex(pub) === expectedPub, 'Ed25519 public key vector 1')
  const sig = ed25519Sign(seed, new Uint8Array(0))
  check(bytesToHex(sig) === expectedSig, 'Ed25519 signature vector 1')
  check(ed25519Verify(sig, new Uint8Array(0), pub), 'Ed25519 verify vector 1')

  const nkeySeed = encodeSeed(PREFIX_BYTE_USER, seed)
  const decoded = decodeSeed(nkeySeed)
  check(decoded.prefix === PREFIX_BYTE_USER, 'NKey prefix')
  const kp = NKeyPair.fromSeed(nkeySeed)
  check(kp.getPublicKey().startsWith('U'), 'NKey public key prefix')
  const nonceSig = kp.sign(encoder.encode('nonce-xyz'))
  check(kp.verify(encoder.encode('nonce-xyz'), nonceSig), 'NKey sign/verify')
  kp.clear()

  const creds = parseCreds(
    '-----BEGIN NATS USER JWT-----\njwt.body.sig\n-----END NATS USER JWT-----\n' +
      '-----BEGIN USER NKEY SEED-----\n' +
      nkeySeed +
      '\n-----END USER NKEY SEED-----\n',
  )
  check(creds.jwt === 'jwt.body.sig', 'creds jwt')
  check(creds.seed === nkeySeed, 'creds seed')

  console.log('HYPER_NATS_NATIVE_CONFORMANCE_OK')
  exit(0)
}

main()
