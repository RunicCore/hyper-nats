import { connect } from '@nats-io/transport-node'

const url = process.env.NATS_URL ?? 'nats://127.0.0.1:14222'
const label = '@nats-io/nats-core (Node 24)'
const payload = new Uint8Array(64)
for (let i = 0; i < payload.length; i++) payload[i] = 65 + (i % 26)

function printResult(name, ops, elapsedMs) {
  const opsSec = Math.round((ops / elapsedMs) * 1_000).toLocaleString('en-US')
  console.log(`[${label}] ${name}: ${ops} ops in ${elapsedMs.toFixed(1)}ms (${opsSec} ops/sec)`)
}

const nc = await connect({ servers: url, name: 'bench-nats-core' })

try {
  // 1. Core PUB/SUB (10,000 msgs)
  {
    const count = 10_000
    const subj = `bench.nc.pubsub.${Date.now()}`
    const sub = nc.subscribe(subj, { max: count })
    await nc.flush()
    const t0 = performance.now()
    const recvDone = (async () => {
      let n = 0
      for await (const _m of sub) n++
      return n
    })()
    for (let i = 0; i < count; i++) {
      nc.publish(subj, payload)
    }
    await nc.flush()
    const received = await recvDone
    printResult('Core PUB/SUB (64B)', received, performance.now() - t0)
  }

  // 2. 100-msg batch (100 batches x 100 msgs = 10,000 msgs)
  {
    const batches = 100
    const batchSize = 100
    const total = batches * batchSize
    const subj = `bench.nc.batch.${Date.now()}`
    const sub = nc.subscribe(subj, { max: total })
    await nc.flush()
    const t0 = performance.now()
    const recvDone = (async () => {
      let n = 0
      for await (const _m of sub) n++
      return n
    })()
    for (let b = 0; b < batches; b++) {
      for (let i = 0; i < batchSize; i++) {
        nc.publish(subj, payload)
      }
      await nc.flush()
    }
    const received = await recvDone
    printResult('Core 100-msg Batch (64B)', received, performance.now() - t0)
  }

  // 3. Request / Reply (2,000 round-trips)
  {
    const count = 2_000
    const subj = `bench.nc.reqrep.${Date.now()}`
    const responder = nc.subscribe(subj, {
      callback: (_err, msg) => {
        msg.respond(payload)
      },
    })
    await nc.flush()
    const t0 = performance.now()
    for (let i = 0; i < count; i++) {
      await nc.request(subj, payload, { timeout: 5_000 })
    }
    const elapsedMs = performance.now() - t0
    await responder.drain()
    printResult('Core Request/Reply (64B)', count, elapsedMs)
  }
} finally {
  await nc.drain()
}
