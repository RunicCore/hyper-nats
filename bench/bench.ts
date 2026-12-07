import { connect } from '../src/index.ts'
import { jetstream, jetstreamManager } from '../src/jetstream/index.ts'
import { createBucket, deleteBucket } from '../src/kv/index.ts'

export interface BenchResult {
  readonly name: string
  readonly ops: number
  readonly elapsedMs: number
  readonly opsPerSec: number
}

function formatResult(label: string, res: BenchResult): string {
  const opsSec = Math.round(res.opsPerSec).toLocaleString('en-US')
  return `[${label}] ${res.name}: ${res.ops} ops in ${res.elapsedMs.toFixed(1)}ms (${opsSec} ops/sec)`
}

export async function runBenchmarks(url: string, label: string): Promise<BenchResult[]> {
  const results: BenchResult[] = []
  const nc = await connect({ servers: [url], name: `bench-${label}` })
  const payload = new Uint8Array(64)
  for (let i = 0; i < payload.length; i++) payload[i] = 65 + (i % 26)

  try {
    // 1. Core PUB/SUB (10,000 msgs)
    {
      const count = 10_000
      const subj = `bench.pubsub.${Date.now()}`
      const sub = nc.subscribe(subj, { max: count })
      await nc.flush()
      const t0 = performance.now()
      const recvDone = (async (): Promise<number> => {
        let n = 0
        for await (const _m of sub) {
          n++
        }
        return n
      })()
      for (let i = 0; i < count; i++) {
        nc.publish(subj, payload)
      }
      await nc.flush()
      const received = await recvDone
      const elapsedMs = performance.now() - t0
      const res: BenchResult = {
        name: 'Core PUB/SUB (64B)',
        ops: received,
        elapsedMs,
        opsPerSec: (received / elapsedMs) * 1_000,
      }
      results.push(res)
      console.log(formatResult(label, res))
    }

    // 2. 100-msg batch (100 batches x 100 msgs = 10,000 msgs)
    {
      const batches = 100
      const batchSize = 100
      const total = batches * batchSize
      const subj = `bench.batch.${Date.now()}`
      const sub = nc.subscribe(subj, { max: total })
      await nc.flush()
      const t0 = performance.now()
      const recvDone = (async (): Promise<number> => {
        let n = 0
        for await (const _m of sub) {
          n++
        }
        return n
      })()
      for (let b = 0; b < batches; b++) {
        for (let i = 0; i < batchSize; i++) {
          nc.publish(subj, payload)
        }
        await nc.flush()
      }
      const received = await recvDone
      const elapsedMs = performance.now() - t0
      const res: BenchResult = {
        name: 'Core 100-msg Batch (64B)',
        ops: received,
        elapsedMs,
        opsPerSec: (received / elapsedMs) * 1_000,
      }
      results.push(res)
      console.log(formatResult(label, res))
    }

    // 3. Request / Reply (2,000 round-trips)
    {
      const count = 2_000
      const subj = `bench.reqrep.${Date.now()}`
      const responder = nc.subscribeCallback(subj, (msg) => {
        msg.respond(payload)
      })
      await nc.flush()
      const t0 = performance.now()
      for (let i = 0; i < count; i++) {
        await nc.request(subj, payload, { timeoutMs: 5_000 })
      }
      const elapsedMs = performance.now() - t0
      await responder.drain()
      const res: BenchResult = {
        name: 'Core Request/Reply (64B)',
        ops: count,
        elapsedMs,
        opsPerSec: (count / elapsedMs) * 1_000,
      }
      results.push(res)
      console.log(formatResult(label, res))
    }

    // 4. JetStream Publish (1,000 acked publishes)
    {
      const count = 1_000
      const streamName = `BENCH_JS_${Date.now()}`
      const jsm = jetstreamManager(nc, { timeoutMs: 5_000 })
      const js = jetstream(nc, { timeoutMs: 5_000 })
      await jsm.streams.add({
        name: streamName,
        subjects: [`${streamName}.*`],
        storage: 'memory',
      })
      try {
        const t0 = performance.now()
        for (let i = 0; i < count; i++) {
          await js.publish(`${streamName}.item`, payload)
        }
        const elapsedMs = performance.now() - t0
        const res: BenchResult = {
          name: 'JetStream Publish (64B)',
          ops: count,
          elapsedMs,
          opsPerSec: (count / elapsedMs) * 1_000,
        }
        results.push(res)
        console.log(formatResult(label, res))
      } finally {
        await jsm.streams.delete(streamName)
      }
    }

    // 5. KV Put & Get (500 puts + 500 gets)
    {
      const count = 500
      const bucketName = `bench_kv_${Date.now()}`
      const js = jetstream(nc, { timeoutMs: 5_000 })
      const store = await createBucket(js, bucketName, { storage: 'memory' })
      try {
        const tPut = performance.now()
        for (let i = 0; i < count; i++) {
          await store.put(`key.${i}`, payload)
        }
        const putMs = performance.now() - tPut
        const putRes: BenchResult = {
          name: 'KV Put (64B)',
          ops: count,
          elapsedMs: putMs,
          opsPerSec: (count / putMs) * 1_000,
        }
        results.push(putRes)
        console.log(formatResult(label, putRes))

        const tGet = performance.now()
        for (let i = 0; i < count; i++) {
          await store.get(`key.${i}`)
        }
        const getMs = performance.now() - tGet
        const getRes: BenchResult = {
          name: 'KV Get (64B)',
          ops: count,
          elapsedMs: getMs,
          opsPerSec: (count / getMs) * 1_000,
        }
        results.push(getRes)
        console.log(formatResult(label, getRes))
      } finally {
        await deleteBucket(js, bucketName)
      }
    }
  } finally {
    await nc.drain()
  }

  return results
}
