import { env, exit } from '@hyperts/sys/process'
import { connect, headers } from '../../src/index.ts'
import { jetstream, jetstreamManager } from '../../src/jetstream/index.ts'
import { createBucket, deleteBucket } from '../../src/kv/index.ts'
import { createObjectStore, deleteObjectStore } from '../../src/obj/index.ts'
import { addService } from '../../src/services/index.ts'

function check(cond: boolean, message: string): void {
  if (!cond) {
    console.error(`SMOKE FAILURE: ${message}`)
    exit(1)
  }
}

async function main(): Promise<void> {
  const url = env.NATS_URL ?? 'nats://127.0.0.1:14222'
  const nc = await connect({ servers: [url], name: 'native-smoke' })

  try {
    // 1. Core pub/sub + headers
    const sub = nc.subscribe('native.smoke.msg', { max: 1 })
    const h = headers()
    h.set('X-Native', 'yes')
    nc.publish('native.smoke.msg', 'hello-native', { headers: h })
    let gotMsg = ''
    let gotHdr = ''
    for await (const m of sub) {
      gotMsg = m.string()
      gotHdr = m.headers?.get('x-native') ?? ''
    }
    check(gotMsg === 'hello-native', 'core pub/sub payload')
    check(gotHdr === 'yes', 'core pub/sub header')

    // 2. Request / Reply
    const rpcSub = nc.subscribeCallback('native.smoke.rpc', (m) => {
      m.respond(`ok:${m.string()}`)
    })
    await nc.flush()
    const rpcReply = await nc.request('native.smoke.rpc', 'ping', { timeoutMs: 3_000 })
    check(rpcReply.string() === 'ok:ping', 'request/reply')
    await rpcSub.drain()

    // 3. JetStream
    const jsm = jetstreamManager(nc, { timeoutMs: 5_000 })
    const js = jetstream(nc, { timeoutMs: 5_000 })
    const streamName = `NATIVE_SMOKE_${Date.now()}`
    await jsm.streams.add({
      name: streamName,
      subjects: [`${streamName}.*`],
      storage: 'memory',
      allow_direct: true,
    })
    try {
      const ack = await js.publish(`${streamName}.a`, 'js-item-1')
      check(ack.seq === 1, 'JetStream publish seq')
      await jsm.consumers.add(streamName, {
        durable_name: 'native_c1',
        deliver_policy: 'all',
        ack_policy: 'explicit',
      })
      const consumer = js.consumer(streamName, 'native_c1')
      const pulled = await consumer.next({ expiresMs: 2_000 })
      check(pulled !== null && pulled.string() === 'js-item-1', 'JetStream pull next')
      if (pulled !== null) {
        await pulled.ackSync(2_000)
      }
    } finally {
      await jsm.streams.delete(streamName)
    }

    // 4. Key-Value
    const kvName = `native_kv_${Date.now()}`
    const store = await createBucket(js, kvName, { storage: 'memory' })
    try {
      const rev = await store.put('k1', 'val1')
      check(rev === 1, 'KV put rev')
      const entry = await store.get('k1')
      check(entry !== null && entry.string() === 'val1', 'KV get')
    } finally {
      await deleteBucket(js, kvName)
    }

    // 5. Object Store
    const objName = `native_obj_${Date.now()}`
    const obs = await createObjectStore(js, objName, { storage: 'memory' })
    try {
      const data = new Uint8Array([10, 20, 30, 40, 50])
      await obs.put({ name: 'sample.bin' }, data)
      const fetched = await obs.getBytes('sample.bin')
      check(fetched.length === 5 && fetched[4] === 50, 'Object Store getBytes')
    } finally {
      await deleteObjectStore(js, objName)
    }

    // 6. Services
    const svc = addService(nc, { name: 'native_svc', version: '1.0.0' })
    svc.addEndpoint('echo', (m) => {
      m.respond(`svc:${m.string()}`)
    })
    await nc.flush()
    const ping = await nc.request('$SRV.PING.native_svc', undefined, { timeoutMs: 3_000 })
    check(ping.string().includes('"name":"native_svc"'), 'Service $SRV.PING')
    const svcReply = await nc.request('echo', 'hi', { timeoutMs: 3_000 })
    check(svcReply.string() === 'svc:hi', 'Service endpoint')
    await svc.stop()

    await nc.drain()
    console.log('HYPER_NATS_NATIVE_SMOKE_OK')
    exit(0)
  } catch (err) {
    console.error('SMOKE ERROR:', err)
    await nc.close()
    exit(1)
  }
}

void main()
