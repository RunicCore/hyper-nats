import {
  MsgHeaders,
  type NatsTlsConfig,
  type NatsTransport,
  type NatsTransportFactory,
  type ParsedServerUrl,
  type ServerInfo,
} from '../../src/index.ts'

export function createSeededRandom(seed: number): () => number {
  let s = seed >>> 0
  return (): number => {
    s = (s + 0x6d2b79f5) >>> 0
    let t = Math.imul(s ^ (s >>> 15), 1 | s)
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296
  }
}

interface MockSub {
  readonly conn: MockClientTransport
  readonly sid: number
  readonly subject: string
  readonly queue: string | undefined
  remainingMax: number | undefined
}

interface StoredStreamMsg {
  readonly seq: number
  readonly subject: string
  readonly data: Uint8Array
  readonly headers: MsgHeaders | undefined
  readonly time: string
}

interface MockStream {
  readonly name: string
  readonly subjects: string[]
  readonly messages: StoredStreamMsg[]
  readonly seenMsgIds: Set<string>
  lastSeq: number
  retention?: string
  storage?: string
  discard?: string
  duplicateWindow?: number
  sealed?: boolean
  denyDelete?: boolean
  denyPurge?: boolean
  allowRollupHdrs?: boolean
}

interface MockConsumer {
  readonly stream: string
  readonly name: string
  readonly filterSubjects: string[]
  readonly deliverPolicy?: string
  readonly ackPolicy?: string
  readonly replayPolicy?: string
  readonly inactiveThreshold?: number
  cursorSeq: number
  consumerSeq: number
  deleted: boolean
}

export function subjectMatches(pattern: string, subject: string): boolean {
  const p = pattern.split('.')
  const s = subject.split('.')
  for (let i = 0; i < p.length; i++) {
    const pt = p[i]
    if (pt === '>') return i < s.length
    if (i >= s.length) return false
    if (pt !== '*' && pt !== s[i]) return false
  }
  return p.length === s.length
}

export class MockClientTransport implements NatsTransport {
  readonly server: MockNatsServer
  readonly url: ParsedServerUrl
  private dataHandler: ((chunk: Uint8Array) => void) | undefined
  private closeHandler: ((hadError: boolean) => void) | undefined
  private errorHandler: ((err: Error) => void) | undefined
  private closed: boolean
  private recvBuf: Uint8Array
  private readonly encoder: InstanceType<typeof TextEncoder>
  private readonly decoder: InstanceType<typeof TextDecoder>
  noResponders: boolean

  constructor(server: MockNatsServer, url: ParsedServerUrl) {
    this.server = server
    this.url = url
    this.dataHandler = undefined
    this.closeHandler = undefined
    this.errorHandler = undefined
    this.closed = false
    this.recvBuf = new Uint8Array(0)
    this.encoder = new TextEncoder()
    this.decoder = new TextDecoder('utf-8', { fatal: false, ignoreBOM: false })
    this.noResponders = true
  }

  emitToClient(bytes: Uint8Array): void {
    if (this.closed || this.dataHandler === undefined) return
    const handler = this.dataHandler
    queueMicrotask(() => {
      if (!this.closed) {
        handler(bytes)
      }
    })
  }

  emitText(text: string): void {
    this.emitToClient(this.encoder.encode(text))
  }

  forceDisconnect(): void {
    if (this.closed) return
    this.closed = true
    this.server.removeClient(this)
    if (this.closeHandler !== undefined) {
      const cb = this.closeHandler
      queueMicrotask(() => cb(true))
    }
  }

  write(chunk: Uint8Array, cb?: (err?: Error | null) => void): boolean {
    if (this.closed) {
      if (cb !== undefined) cb(new Error('Transport closed'))
      return false
    }
    const merged = new Uint8Array(this.recvBuf.length + chunk.length)
    merged.set(this.recvBuf, 0)
    merged.set(chunk, this.recvBuf.length)
    this.recvBuf = merged
    this.processIncoming()
    if (cb !== undefined) cb(null)
    return true
  }

  cork(): void {}
  uncork(): void {}

  end(cb?: () => void): void {
    this.closed = true
    this.server.removeClient(this)
    if (cb !== undefined) queueMicrotask(cb)
  }

  destroy(err?: Error): void {
    const wasClosed = this.closed
    this.closed = true
    this.server.removeClient(this)
    if (!wasClosed && err !== undefined && this.errorHandler !== undefined) {
      this.errorHandler(err)
    }
  }

  onData(handler: (chunk: Uint8Array) => void): void {
    this.dataHandler = handler
    if (!this.server.suppressInitialInfo) {
      this.emitText(`INFO ${JSON.stringify(this.server.getInfo(this.url))}\r\n`)
    }
  }

  onClose(handler: (hadError: boolean) => void): void {
    this.closeHandler = handler
  }

  onError(handler: (err: Error) => void): void {
    this.errorHandler = handler
  }

  private findCrLf(buf: Uint8Array, start: number): number {
    for (let i = start; i < buf.length - 1; i++) {
      if (buf[i] === 13 && buf[i + 1] === 10) return i
    }
    return -1
  }

  private processIncoming(): void {
    while (this.recvBuf.length > 0 && !this.closed) {
      const cr = this.findCrLf(this.recvBuf, 0)
      if (cr === -1) break
      const line = this.decoder.decode(this.recvBuf.subarray(0, cr))
      const parts = line.split(' ').filter((p: string) => p.length > 0)
      const op = (parts[0] ?? '').toUpperCase()

      if (op === 'PING') {
        this.recvBuf = this.recvBuf.slice(cr + 2)
        if (!this.server.suppressPong) {
          this.emitText('PONG\r\n')
        }
        continue
      }
      if (op === 'PONG') {
        this.recvBuf = this.recvBuf.slice(cr + 2)
        continue
      }
      if (op === 'CONNECT') {
        this.recvBuf = this.recvBuf.slice(cr + 2)
        const jsonStart = line.indexOf('{')
        if (jsonStart !== -1) {
          try {
            const val: unknown = JSON.parse(line.slice(jsonStart))
            if (typeof val === 'object' && val !== null && !Array.isArray(val)) {
              const rec: Record<string, unknown> = {}
              for (const [k, v] of Object.entries(val)) rec[k] = v
              this.server.connectPayloads.push(rec)
            }
          } catch {
            // ignore
          }
        }
        continue
      }
      if (op === 'SUB') {
        this.recvBuf = this.recvBuf.slice(cr + 2)
        const subject = parts[1] ?? ''
        const queue = parts.length === 4 ? parts[2] : undefined
        const sid = Number.parseInt(parts.length === 4 ? (parts[3] ?? '0') : (parts[2] ?? '0'), 10)
        this.server.addSub(this, sid, subject, queue)
        continue
      }
      if (op === 'UNSUB') {
        this.recvBuf = this.recvBuf.slice(cr + 2)
        const sid = Number.parseInt(parts[1] ?? '0', 10)
        const max = parts[2] !== undefined ? Number.parseInt(parts[2], 10) : undefined
        this.server.unsub(this, sid, max)
        continue
      }
      if (op === 'PUB' || op === 'HPUB') {
        const isHpub = op === 'HPUB'
        let subject = ''
        let reply: string | undefined
        let hdrLen = 0
        let totalLen = 0
        if (!isHpub) {
          subject = parts[1] ?? ''
          if (parts.length === 4) {
            reply = parts[2]
            totalLen = Number.parseInt(parts[3] ?? '0', 10)
          } else {
            totalLen = Number.parseInt(parts[2] ?? '0', 10)
          }
        } else {
          subject = parts[1] ?? ''
          if (parts.length === 5) {
            reply = parts[2]
            hdrLen = Number.parseInt(parts[3] ?? '0', 10)
            totalLen = Number.parseInt(parts[4] ?? '0', 10)
          } else {
            hdrLen = Number.parseInt(parts[2] ?? '0', 10)
            totalLen = Number.parseInt(parts[3] ?? '0', 10)
          }
        }
        const frameEnd = cr + 2 + totalLen + 2
        if (this.recvBuf.length < frameEnd) break
        const payloadStart = cr + 2
        const rawHdr = isHpub ? this.recvBuf.slice(payloadStart, payloadStart + hdrLen) : undefined
        const body = this.recvBuf.slice(payloadStart + hdrLen, payloadStart + totalLen)
        this.recvBuf = this.recvBuf.slice(frameEnd)
        this.server.handlePublish(this, subject, reply, body, rawHdr)
        continue
      }
      this.recvBuf = this.recvBuf.slice(cr + 2)
    }
  }
}

export class MockNatsServer {
  readonly clients: Set<MockClientTransport>
  readonly connectPayloads: Record<string, unknown>[]
  readonly subFrames: Array<{ readonly sid: number; readonly subject: string; readonly queue: string | undefined }>
  readonly deletedConsumers: string[]
  readonly createdConsumers: string[]
  private readonly subs: MockSub[]
  private readonly streams: Map<string, MockStream>
  private readonly consumers: Map<string, MockConsumer>
  private readonly batches: Map<string, number>
  private readonly encoder: InstanceType<typeof TextEncoder>
  private readonly decoder: InstanceType<typeof TextDecoder>
  private readonly randomFn: () => number
  connectUrls: string[]
  failNextConnects: number
  injectNextPull409LeadershipChange: boolean
  injectNextPullHeartbeatLastConsumer: number | undefined
  suppressInitialInfo: boolean
  suppressPong: boolean
  disableJetStream: boolean
  silentDirectGet: boolean
  failNextAckSync: boolean
  connectCount: number

  constructor(seed = 42) {
    this.clients = new Set<MockClientTransport>()
    this.connectPayloads = []
    this.subFrames = []
    this.deletedConsumers = []
    this.createdConsumers = []
    this.subs = []
    this.streams = new Map<string, MockStream>()
    this.consumers = new Map<string, MockConsumer>()
    this.batches = new Map<string, number>()
    this.encoder = new TextEncoder()
    this.decoder = new TextDecoder('utf-8', { fatal: false, ignoreBOM: false })
    this.randomFn = createSeededRandom(seed)
    this.connectUrls = []
    this.failNextConnects = 0
    this.injectNextPull409LeadershipChange = false
    this.injectNextPullHeartbeatLastConsumer = undefined
    this.suppressInitialInfo = false
    this.suppressPong = false
    this.disableJetStream = false
    this.silentDirectGet = false
    this.failNextAckSync = false
    this.connectCount = 0
  }

  getInfo(url: ParsedServerUrl): ServerInfo {
    return {
      server_id: `MOCK_${url.host}_${url.port}`,
      version: '2.11.0-mock',
      host: url.host,
      port: url.port,
      headers: true,
      max_payload: 1_048_576,
      proto: 1,
      jetstream: !this.disableJetStream,
      connect_urls: this.connectUrls.length > 0 ? this.connectUrls : undefined,
    }
  }

  createTransportFactory(): NatsTransportFactory {
    return async (
      url: ParsedServerUrl,
      _tls: NatsTlsConfig,
      _timeoutMs: number,
    ): Promise<NatsTransport> => {
      if (this.failNextConnects > 0) {
        this.failNextConnects--
        throw new Error(`Simulated connection failure to ${url.host}:${url.port}`)
      }
      this.connectCount++
      const client = new MockClientTransport(this, url)
      this.clients.add(client)
      return client
    }
  }

  removeClient(client: MockClientTransport): void {
    this.clients.delete(client)
    for (let i = this.subs.length - 1; i >= 0; i--) {
      if (this.subs[i]?.conn === client) {
        this.subs.splice(i, 1)
      }
    }
  }

  addSub(conn: MockClientTransport, sid: number, subject: string, queue: string | undefined): void {
    this.subFrames.push({ sid, subject, queue })
    this.subs.push({ conn, sid, subject, queue, remainingMax: undefined })
  }

  unsub(conn: MockClientTransport, sid: number, max: number | undefined): void {
    for (let i = this.subs.length - 1; i >= 0; i--) {
      const sub = this.subs[i]
      if (sub !== undefined && sub.conn === conn && sub.sid === sid) {
        if (max === undefined) {
          this.subs.splice(i, 1)
        } else {
          sub.remainingMax = max
        }
      }
    }
  }

  triggerLdm(client: MockClientTransport): void {
    const info = { ...this.getInfo(client.url), ldm: true }
    client.emitText(`INFO ${JSON.stringify(info)}\r\n`)
  }

  sendServerErr(client: MockClientTransport, message: string): void {
    client.emitText(`-ERR '${message}'\r\n`)
  }

  private deliverRaw(
    sub: MockSub,
    subject: string,
    reply: string | undefined,
    body: Uint8Array,
    rawHdr: Uint8Array | undefined,
  ): void {
    let frame: Uint8Array
    if (rawHdr !== undefined && rawHdr.length > 0) {
      const total = rawHdr.length + body.length
      const ctrl =
        reply !== undefined
          ? `HMSG ${subject} ${sub.sid} ${reply} ${rawHdr.length} ${total}\r\n`
          : `HMSG ${subject} ${sub.sid} ${rawHdr.length} ${total}\r\n`
      const ctrlBytes = this.encoder.encode(ctrl)
      frame = new Uint8Array(ctrlBytes.length + total + 2)
      frame.set(ctrlBytes, 0)
      frame.set(rawHdr, ctrlBytes.length)
      frame.set(body, ctrlBytes.length + rawHdr.length)
      frame[frame.length - 2] = 13
      frame[frame.length - 1] = 10
    } else {
      const ctrl =
        reply !== undefined
          ? `MSG ${subject} ${sub.sid} ${reply} ${body.length}\r\n`
          : `MSG ${subject} ${sub.sid} ${body.length}\r\n`
      const ctrlBytes = this.encoder.encode(ctrl)
      frame = new Uint8Array(ctrlBytes.length + body.length + 2)
      frame.set(ctrlBytes, 0)
      frame.set(body, ctrlBytes.length)
      frame[frame.length - 2] = 13
      frame[frame.length - 1] = 10
    }
    sub.conn.emitToClient(frame)
    if (sub.remainingMax !== undefined) {
      sub.remainingMax--
      if (sub.remainingMax <= 0) {
        const idx = this.subs.indexOf(sub)
        if (idx !== -1) this.subs.splice(idx, 1)
      }
    }
  }

  private parseSimpleHeaders(rawHdr: Uint8Array | undefined): MsgHeaders | undefined {
    if (rawHdr === undefined || rawHdr.length === 0) return undefined
    const text = this.decoder.decode(rawHdr)
    const lines = text.split('\r\n')
    const hdrs = new MsgHeaders()
    for (let i = 1; i < lines.length; i++) {
      const line = lines[i]
      if (line === undefined || line.length === 0) break
      const idx = line.indexOf(':')
      if (idx > 0) {
        hdrs.append(line.slice(0, idx).trim(), line.slice(idx + 1).trim())
      }
    }
    return hdrs
  }

  handlePublish(
    sender: MockClientTransport,
    subject: string,
    reply: string | undefined,
    body: Uint8Array,
    rawHdr: Uint8Array | undefined,
  ): void {
    // Handle mock JetStream API requests
    if (subject.startsWith('$JS.API.')) {
      if (this.disableJetStream) {
        if (reply !== undefined && sender.noResponders) {
          const noRespHdr = this.encoder.encode('NATS/1.0 503\r\n\r\n')
          this.publishFromServer(reply, new Uint8Array(0), noRespHdr)
        }
        return
      }
      this.handleJsApi(sender, subject, reply, body)
      return
    }
    if (subject.startsWith('$JS.ACK.')) {
      if (this.failNextAckSync && reply !== undefined) {
        this.failNextAckSync = false
        const noRespHdr = this.encoder.encode('NATS/1.0 503\r\n\r\n')
        this.publishFromServer(reply, new Uint8Array(0), noRespHdr)
        return
      }
      if (reply !== undefined) {
        this.publishFromServer(reply, this.encoder.encode('+OK'), undefined)
      }
      return
    }

    // Check if any JetStream stream captures this subject
    const matchedStream = this.findStreamForSubject(subject)
    if (matchedStream !== undefined) {
      this.handleStreamPublish(matchedStream, subject, reply, body, rawHdr)
      return
    }

    // Core NATS pub/sub routing
    const delivered = this.routeToSubs(subject, reply, body, rawHdr)
    if (!delivered && reply !== undefined && sender.noResponders) {
      const noRespHdr = this.encoder.encode('NATS/1.0 503\r\n\r\n')
      this.publishFromServer(reply, new Uint8Array(0), noRespHdr)
    }
  }

  private routeToSubs(
    subject: string,
    reply: string | undefined,
    body: Uint8Array,
    rawHdr: Uint8Array | undefined,
    wireSubject?: string,
  ): boolean {
    const deliverSubject = wireSubject ?? subject
    const queueGroups = new Map<string, MockSub[]>()
    let matched = false
    const snapshot = this.subs.slice()
    for (let i = 0; i < snapshot.length; i++) {
      const sub = snapshot[i]
      if (sub === undefined || !subjectMatches(sub.subject, subject)) continue
      matched = true
      if (sub.queue !== undefined && sub.queue.length > 0) {
        const list = queueGroups.get(sub.queue) ?? []
        list.push(sub)
        queueGroups.set(sub.queue, list)
      } else {
        this.deliverRaw(sub, deliverSubject, reply, body, rawHdr)
      }
    }
    for (const group of queueGroups.values()) {
      const idx = Math.floor(this.randomFn() * group.length)
      const chosen = group[idx]
      if (chosen !== undefined) {
        this.deliverRaw(chosen, deliverSubject, reply, body, rawHdr)
      }
    }
    return matched
  }

  private publishFromServer(
    subject: string,
    body: Uint8Array,
    rawHdr: Uint8Array | undefined,
    reply?: string,
    wireSubject?: string,
  ): void {
    this.routeToSubs(subject, reply, body, rawHdr, wireSubject)
  }

  private findStreamForSubject(subject: string): MockStream | undefined {
    for (const stream of this.streams.values()) {
      for (let i = 0; i < stream.subjects.length; i++) {
        const pat = stream.subjects[i]
        if (pat !== undefined && subjectMatches(pat, subject)) {
          return stream
        }
      }
    }
    return undefined
  }

  private handleStreamPublish(
    stream: MockStream,
    subject: string,
    reply: string | undefined,
    body: Uint8Array,
    rawHdr: Uint8Array | undefined,
  ): void {
    const hdrs = this.parseSimpleHeaders(rawHdr)
    const batchId = hdrs?.get('Nats-Batch-Id')
    if (batchId !== undefined) {
      const count = (this.batches.get(batchId) ?? 0) + 1
      this.batches.set(batchId, count)
      stream.lastSeq++
      stream.messages.push({
        seq: stream.lastSeq,
        subject,
        data: body.slice(),
        headers: hdrs,
        time: new Date().toISOString(),
      })
      if (hdrs?.get('Nats-Batch-Commit') === '1' && reply !== undefined) {
        this.batches.delete(batchId)
        const ack = JSON.stringify({
          stream: stream.name,
          seq: stream.lastSeq,
          batch: batchId,
          count,
        })
        this.publishFromServer(reply, this.encoder.encode(ack), undefined)
      }
      return
    }

    const msgId = hdrs?.get('Nats-Msg-Id')
    if (msgId !== undefined && stream.seenMsgIds.has(msgId)) {
      if (reply !== undefined) {
        const ack = JSON.stringify({ stream: stream.name, seq: stream.lastSeq, duplicate: true })
        this.publishFromServer(reply, this.encoder.encode(ack), undefined)
      }
      return
    }
    const expLastSubjSeq = hdrs?.get('Nats-Expected-Last-Subject-Sequence')
    if (expLastSubjSeq !== undefined) {
      const expected = Number.parseInt(expLastSubjSeq, 10)
      let actualLast = 0
      for (let i = stream.messages.length - 1; i >= 0; i--) {
        const m = stream.messages[i]
        if (m !== undefined && m.subject === subject) {
          actualLast = m.seq
          break
        }
      }
      if (actualLast !== expected) {
        if (reply !== undefined) {
          const errResp = JSON.stringify({
            error: {
              code: 400,
              err_code: 10071,
              description: `wrong last sequence: ${actualLast}`,
            },
          })
          this.publishFromServer(reply, this.encoder.encode(errResp), undefined)
        }
        return
      }
    }

    if (hdrs?.get('Nats-Rollup') === 'sub') {
      for (let i = stream.messages.length - 1; i >= 0; i--) {
        if (stream.messages[i]?.subject === subject) {
          stream.messages.splice(i, 1)
        }
      }
    }

    stream.lastSeq++
    if (msgId !== undefined) stream.seenMsgIds.add(msgId)
    stream.messages.push({
      seq: stream.lastSeq,
      subject,
      data: body.slice(),
      headers: hdrs,
      time: new Date().toISOString(),
    })

    if (reply !== undefined) {
      const ack = JSON.stringify({ stream: stream.name, seq: stream.lastSeq, duplicate: false })
      this.publishFromServer(reply, this.encoder.encode(ack), undefined)
    }
  }

  private replyJson(reply: string | undefined, obj: unknown): void {
    if (reply === undefined) return
    this.publishFromServer(reply, this.encoder.encode(JSON.stringify(obj)), undefined)
  }

  private handleJsApi(
    _sender: MockClientTransport,
    subject: string,
    reply: string | undefined,
    body: Uint8Array,
  ): void {
    const bodyText = body.length > 0 ? this.decoder.decode(body) : '{}'
    let parsed: Record<string, unknown> = {}
    try {
      const val: unknown = JSON.parse(bodyText)
      if (typeof val === 'object' && val !== null && !Array.isArray(val)) {
        const entries = Object.entries(val)
        for (let i = 0; i < entries.length; i++) {
          const pair = entries[i]
          if (pair !== undefined) parsed[pair[0]] = pair[1]
        }
      }
    } catch {
      // ignore
    }

    if (subject.startsWith('$JS.API.STREAM.CREATE.')) {
      const name = subject.slice('$JS.API.STREAM.CREATE.'.length)
      const rawSubjs = parsed.subjects
      const subjs: string[] = []
      if (Array.isArray(rawSubjs)) {
        for (let i = 0; i < rawSubjs.length; i++) {
          const s: unknown = rawSubjs[i]
          if (typeof s === 'string') subjs.push(s)
        }
      }
      const stream: MockStream = {
        name,
        subjects: subjs,
        messages: [],
        seenMsgIds: new Set<string>(),
        lastSeq: 0,
        retention: typeof parsed.retention === 'string' ? parsed.retention : 'limits',
        storage: typeof parsed.storage === 'string' ? parsed.storage : 'file',
        discard: typeof parsed.discard === 'string' ? parsed.discard : 'old',
        duplicateWindow: typeof parsed.duplicate_window === 'number' ? parsed.duplicate_window : undefined,
        sealed: parsed.sealed === true,
        denyDelete: parsed.deny_delete === true,
        denyPurge: parsed.deny_purge === true,
        allowRollupHdrs: parsed.allow_rollup_hdrs === true,
      }
      this.streams.set(name, stream)
      this.replyJson(reply, this.streamInfoJson(stream))
      return
    }

    if (subject.startsWith('$JS.API.STREAM.UPDATE.')) {
      const name = subject.slice('$JS.API.STREAM.UPDATE.'.length)
      const stream = this.streams.get(name)
      if (stream === undefined) {
        this.replyJson(reply, { error: { code: 404, err_code: 10059, description: 'stream not found' } })
        return
      }
      if (typeof parsed.sealed === 'boolean') stream.sealed = parsed.sealed
      if (typeof parsed.deny_delete === 'boolean') stream.denyDelete = parsed.deny_delete
      if (typeof parsed.deny_purge === 'boolean') stream.denyPurge = parsed.deny_purge
      if (typeof parsed.allow_rollup_hdrs === 'boolean') stream.allowRollupHdrs = parsed.allow_rollup_hdrs
      if (typeof parsed.retention === 'string') stream.retention = parsed.retention
      if (typeof parsed.storage === 'string') stream.storage = parsed.storage
      if (typeof parsed.discard === 'string') stream.discard = parsed.discard
      this.replyJson(reply, this.streamInfoJson(stream))
      return
    }

    if (subject.startsWith('$JS.API.STREAM.INFO.')) {
      const name = subject.slice('$JS.API.STREAM.INFO.'.length)
      const stream = this.streams.get(name)
      if (stream === undefined) {
        this.replyJson(reply, { error: { code: 404, err_code: 10059, description: 'stream not found' } })
        return
      }
      this.replyJson(reply, this.streamInfoJson(stream))
      return
    }

    if (subject.startsWith('$JS.API.STREAM.MSG.GET.')) {
      const name = subject.slice('$JS.API.STREAM.MSG.GET.'.length)
      const stream = this.streams.get(name)
      if (stream === undefined) {
        this.replyJson(reply, { error: { code: 404, err_code: 10059, description: 'stream not found' } })
        return
      }
      let found: StoredStreamMsg | undefined
      if (typeof parsed.seq === 'number') {
        found = stream.messages.find((m) => m.seq === parsed.seq)
      } else if (typeof parsed.last_by_subj === 'string') {
        for (let i = stream.messages.length - 1; i >= 0; i--) {
          if (stream.messages[i]?.subject === parsed.last_by_subj) {
            found = stream.messages[i]
            break
          }
        }
      }
      if (found === undefined) {
        this.replyJson(reply, { error: { code: 404, err_code: 10037, description: 'no message found' } })
        return
      }
      const msgObj: Record<string, unknown> = {
        subject: found.subject,
        seq: found.seq,
        data: Buffer.from(found.data).toString('base64'),
        time: found.time,
      }
      if (found.headers !== undefined) {
        msgObj.hdrs = Buffer.from(found.headers.encode()).toString('base64')
      }
      this.replyJson(reply, { message: msgObj })
      return
    }

    if (subject.startsWith('$JS.API.STREAM.DELETE.')) {
      const name = subject.slice('$JS.API.STREAM.DELETE.'.length)
      const existed = this.streams.delete(name)
      this.replyJson(reply, { success: existed })
      return
    }

    if (subject.startsWith('$JS.API.STREAM.PURGE.')) {
      const name = subject.slice('$JS.API.STREAM.PURGE.'.length)
      const stream = this.streams.get(name)
      if (stream === undefined) {
        this.replyJson(reply, { error: { code: 404, err_code: 10059, description: 'stream not found' } })
        return
      }
      const filter = typeof parsed.filter === 'string' ? parsed.filter : undefined
      let purged = 0
      if (filter !== undefined) {
        for (let i = stream.messages.length - 1; i >= 0; i--) {
          const m = stream.messages[i]
          if (m !== undefined && subjectMatches(filter, m.subject)) {
            stream.messages.splice(i, 1)
            purged++
          }
        }
      } else {
        purged = stream.messages.length
        stream.messages.length = 0
      }
      this.replyJson(reply, { success: true, purged })
      return
    }

    if (subject.startsWith('$JS.API.DIRECT.GET.')) {
      if (this.silentDirectGet) {
        return
      }
      const rest = subject.slice('$JS.API.DIRECT.GET.'.length)
      const dot = rest.indexOf('.')
      const streamName = dot === -1 ? rest : rest.slice(0, dot)
      const directSubj = dot === -1 ? undefined : rest.slice(dot + 1)
      const stream = this.streams.get(streamName)
      if (stream === undefined) {
        const hdr = new MsgHeaders(404, 'Stream Not Found').encode()
        if (reply !== undefined) this.publishFromServer(reply, new Uint8Array(0), hdr)
        return
      }
      if (Array.isArray(parsed.multi_last)) {
        const patterns: string[] = []
        for (let i = 0; i < parsed.multi_last.length; i++) {
          const item: unknown = parsed.multi_last[i]
          if (typeof item === 'string') patterns.push(item)
        }
        const latestBySubj = new Map<string, StoredStreamMsg>()
        for (let i = 0; i < stream.messages.length; i++) {
          const m = stream.messages[i]
          if (m === undefined) continue
          for (let j = 0; j < patterns.length; j++) {
            const p = patterns[j]
            if (p !== undefined && subjectMatches(p, m.subject)) {
              latestBySubj.set(m.subject, m)
              break
            }
          }
        }
        for (const m of latestBySubj.values()) {
          if (reply !== undefined) this.sendDirectMsg(reply, stream.name, m)
        }
        if (reply !== undefined) {
          this.publishFromServer(reply, new Uint8Array(0), new MsgHeaders(204, 'EOB').encode())
        }
        return
      }
      if (typeof parsed.batch === 'number') {
        const startSeq = typeof parsed.seq === 'number' ? parsed.seq : 1
        const filterSubj = typeof parsed.next_by_subj === 'string' ? parsed.next_by_subj : undefined
        let sent = 0
        for (let i = 0; i < stream.messages.length && sent < parsed.batch; i++) {
          const m = stream.messages[i]
          if (m !== undefined && m.seq >= startSeq && (filterSubj === undefined || subjectMatches(filterSubj, m.subject))) {
            if (reply !== undefined) this.sendDirectMsg(reply, stream.name, m)
            sent++
          }
        }
        if (reply !== undefined) {
          this.publishFromServer(reply, new Uint8Array(0), new MsgHeaders(204, 'EOB').encode())
        }
        return
      }
      let found: StoredStreamMsg | undefined
      if (directSubj !== undefined) {
        for (let i = stream.messages.length - 1; i >= 0; i--) {
          if (stream.messages[i]?.subject === directSubj) {
            found = stream.messages[i]
            break
          }
        }
      } else if (typeof parsed.seq === 'number') {
        found = stream.messages.find((m) => m.seq === parsed.seq)
      }
      if (found === undefined) {
        if (reply !== undefined) {
          this.publishFromServer(reply, new Uint8Array(0), new MsgHeaders(404, 'Message Not Found').encode())
        }
        return
      }
      if (reply !== undefined) this.sendDirectMsg(reply, stream.name, found)
      return
    }

    if (subject.startsWith('$JS.API.CONSUMER.CREATE.')) {
      const rest = subject.slice('$JS.API.CONSUMER.CREATE.'.length)
      const parts = rest.split('.')
      const streamName = parts[0] ?? ''
      const consumerName = parts[1] ?? `ephemeral_${Math.floor(this.randomFn() * 1_000_000)}`
      const filterSubjects: string[] = []
      let deliverPolicy: string | undefined
      let ackPolicy: string | undefined
      let replayPolicy: string | undefined
      let inactiveThreshold: number | undefined
      let optStartSeq = 0
      const cfgRaw = parsed.config
      if (typeof cfgRaw === 'object' && cfgRaw !== null && !Array.isArray(cfgRaw)) {
        const entries = Object.entries(cfgRaw)
        for (let i = 0; i < entries.length; i++) {
          const pair = entries[i]
          if (pair === undefined) continue
          if (pair[0] === 'filter_subjects' && Array.isArray(pair[1])) {
            for (let j = 0; j < pair[1].length; j++) {
              const f: unknown = pair[1][j]
              if (typeof f === 'string') filterSubjects.push(f)
            }
          } else if (pair[0] === 'deliver_policy' && typeof pair[1] === 'string') {
            deliverPolicy = pair[1]
          } else if (pair[0] === 'ack_policy' && typeof pair[1] === 'string') {
            ackPolicy = pair[1]
          } else if (pair[0] === 'replay_policy' && typeof pair[1] === 'string') {
            replayPolicy = pair[1]
          } else if (pair[0] === 'inactive_threshold' && typeof pair[1] === 'number') {
            inactiveThreshold = pair[1]
          } else if (pair[0] === 'opt_start_seq' && typeof pair[1] === 'number') {
            optStartSeq = pair[1]
          }
        }
      }
      const consumer: MockConsumer = {
        stream: streamName,
        name: consumerName,
        filterSubjects,
        deliverPolicy,
        ackPolicy,
        replayPolicy,
        inactiveThreshold,
        cursorSeq: optStartSeq > 0 ? optStartSeq - 1 : 0,
        consumerSeq: 0,
        deleted: false,
      }
      this.consumers.set(`${streamName}:${consumerName}`, consumer)
      this.createdConsumers.push(`${streamName}:${consumerName}`)
      this.replyJson(reply, this.consumerInfoJson(consumer))
      return
    }

    if (subject.startsWith('$JS.API.CONSUMER.INFO.')) {
      const parts = subject.slice('$JS.API.CONSUMER.INFO.'.length).split('.')
      const consumer = this.consumers.get(`${parts[0] ?? ''}:${parts[1] ?? ''}`)
      if (consumer === undefined || consumer.deleted) {
        this.replyJson(reply, { error: { code: 404, err_code: 10014, description: 'consumer not found' } })
        return
      }
      this.replyJson(reply, this.consumerInfoJson(consumer))
      return
    }

    if (subject.startsWith('$JS.API.CONSUMER.DELETE.')) {
      const parts = subject.slice('$JS.API.CONSUMER.DELETE.'.length).split('.')
      const key = `${parts[0] ?? ''}:${parts[1] ?? ''}`
      const consumer = this.consumers.get(key)
      if (consumer !== undefined) consumer.deleted = true
      const deleted = this.consumers.delete(key)
      if (deleted) this.deletedConsumers.push(key)
      this.replyJson(reply, { success: deleted })
      return
    }

    if (subject.startsWith('$JS.API.CONSUMER.MSG.NEXT.')) {
      const parts = subject.slice('$JS.API.CONSUMER.MSG.NEXT.'.length).split('.')
      const streamName = parts[0] ?? ''
      const consumerName = parts[1] ?? ''
      const consumer = this.consumers.get(`${streamName}:${consumerName}`)
      const stream = this.streams.get(streamName)
      if (reply === undefined) return
      if (consumer === undefined || consumer.deleted || stream === undefined) {
        const hdr = new MsgHeaders(409, 'Consumer Deleted').encode()
        this.publishFromServer(reply, new Uint8Array(0), hdr)
        return
      }
      if (this.injectNextPullHeartbeatLastConsumer !== undefined) {
        const lastCons = this.injectNextPullHeartbeatLastConsumer
        this.injectNextPullHeartbeatLastConsumer = undefined
        const hdr = new MsgHeaders(100, 'Idle Heartbeat')
        hdr.set('Nats-Last-Consumer', String(lastCons))
        hdr.set('Nats-Last-Stream', String(stream.lastSeq))
        this.publishFromServer(reply, new Uint8Array(0), hdr.encode())
        return
      }
      if (this.injectNextPull409LeadershipChange) {
        this.injectNextPull409LeadershipChange = false
        const hdr = new MsgHeaders(409, 'Leadership Change').encode()
        this.publishFromServer(reply, new Uint8Array(0), hdr)
        return
      }
      const batch = typeof parsed.batch === 'number' ? parsed.batch : 1
      const matching: StoredStreamMsg[] = []
      for (let i = 0; i < stream.messages.length; i++) {
        const m = stream.messages[i]
        if (m === undefined || m.seq <= consumer.cursorSeq) continue
        if (
          consumer.filterSubjects.length > 0 &&
          !consumer.filterSubjects.some((f) => subjectMatches(f, m.subject))
        ) {
          continue
        }
        matching.push(m)
      }
      const toSend = matching.slice(0, batch)
      for (let i = 0; i < toSend.length; i++) {
        const m = toSend[i]
        if (m === undefined) continue
        consumer.cursorSeq = m.seq
        consumer.consumerSeq++
        const remainingPending = matching.length - (i + 1)
        const ackReply = `$JS.ACK.${stream.name}.${consumer.name}.1.${m.seq}.${consumer.consumerSeq}.${BigInt(Date.now()) * 1_000_000n}.${remainingPending}`
        const rawHdr = m.headers !== undefined ? m.headers.encode() : undefined
        this.publishFromServer(reply, m.data, rawHdr, ackReply, m.subject)
      }
      if (toSend.length === 0) {
        const hdr = new MsgHeaders(408, 'Request Timeout').encode()
        this.publishFromServer(reply, new Uint8Array(0), hdr)
      }
    }
  }

  private sendDirectMsg(reply: string, streamName: string, m: StoredStreamMsg): void {
    const hdrs = new MsgHeaders()
    hdrs.set('Nats-Stream', streamName)
    hdrs.set('Nats-Sequence', String(m.seq))
    hdrs.set('Nats-Subject', m.subject)
    hdrs.set('Nats-Time-Stamp', m.time)
    if (m.headers !== undefined) {
      const entries = m.headers.entries()
      for (let i = 0; i < entries.length; i++) {
        const e = entries[i]
        if (e !== undefined && e[1][0] !== undefined) {
          hdrs.set(e[0], e[1][0])
        }
      }
    }
    this.publishFromServer(reply, m.data, hdrs.encode())
  }

  private streamInfoJson(stream: MockStream): Record<string, unknown> {
    return {
      config: {
        name: stream.name,
        subjects: stream.subjects,
        retention: stream.retention,
        storage: stream.storage,
        discard: stream.discard,
        duplicate_window: stream.duplicateWindow,
        allow_direct: true,
        allow_rollup_hdrs: stream.allowRollupHdrs,
        deny_delete: stream.denyDelete,
        deny_purge: stream.denyPurge,
        sealed: stream.sealed,
      },
      state: {
        messages: stream.messages.length,
        bytes: stream.messages.reduce((acc, m) => acc + m.data.length, 0),
        first_seq: stream.messages[0]?.seq ?? 0,
        last_seq: stream.lastSeq,
        consumer_count: 0,
      },
      created: new Date().toISOString(),
    }
  }

  private consumerInfoJson(consumer: MockConsumer): Record<string, unknown> {
    const stream = this.streams.get(consumer.stream)
    let pending = 0
    if (stream !== undefined) {
      for (let i = 0; i < stream.messages.length; i++) {
        const m = stream.messages[i]
        if (m === undefined || m.seq <= consumer.cursorSeq) continue
        if (
          consumer.filterSubjects.length > 0 &&
          !consumer.filterSubjects.some((f) => subjectMatches(f, m.subject))
        ) {
          continue
        }
        pending++
      }
    }
    return {
      stream_name: consumer.stream,
      name: consumer.name,
      created: new Date().toISOString(),
      config: {
        durable_name: consumer.name,
        deliver_policy: consumer.deliverPolicy,
        ack_policy: consumer.ackPolicy,
        replay_policy: consumer.replayPolicy,
        inactive_threshold: consumer.inactiveThreshold,
        filter_subjects: consumer.filterSubjects,
      },
      num_ack_pending: 0,
      num_redelivered: 0,
      num_waiting: 0,
      num_pending: pending,
    }
  }
}
