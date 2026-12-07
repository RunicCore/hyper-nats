import assert from 'node:assert/strict'
import { execFileSync } from 'node:child_process'
import { describe, it } from 'node:test'
import { connect } from '../../src/index.ts'
import { jetstream, jetstreamManager } from '../../src/jetstream/index.ts'

const LIVE = process.env.NATS_CLUSTER_LIVE === '1'
const CLUSTER_URLS = (
  process.env.NATS_CLUSTER_URLS ??
  'nats://127.0.0.1:14322,nats://127.0.0.1:14323,nats://127.0.0.1:14324'
).split(',')
const CLUSTER_CONTAINERS = (process.env.NATS_CLUSTER_CONTAINERS ?? '').split(',').filter((s) => s.length > 0)

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

describe('Live 3-Node Raft JetStream Cluster Integration', { skip: !LIVE }, () => {
  it('discovers INFO.connect_urls, replicates num_replicas: 3 stream, and recovers OrderedConsumer across node failover', async () => {
    const seedUrl = CLUSTER_URLS[0] ?? 'nats://127.0.0.1:14322'
    await using nc = await connect({
      servers: [seedUrl],
      name: 'cluster-test',
      noRandomize: true,
      reconnect: true,
      maxReconnectAttempts: -1,
      reconnectTimeWaitMs: 200,
      reconnectJitterMs: 50,
    })

    // Wait briefly for cluster gossip connect_urls if needed
    let discovered = nc.getServerInfo()?.connect_urls ?? []
    for (let i = 0; i < 10 && discovered.length === 0; i++) {
      await sleep(150)
      discovered = nc.getServerInfo()?.connect_urls ?? []
    }
    assert.ok(discovered.length >= 2, `Expected >= 2 connect_urls, got ${JSON.stringify(discovered)}`)

    const jsm = jetstreamManager(nc, { timeoutMs: 8_000 })
    const js = jetstream(nc, { timeoutMs: 8_000 })
    const streamName = `CLUSTER_EVENTS_${Date.now()}`

    await jsm.streams.add({
      name: streamName,
      subjects: [`${streamName}.*`],
      num_replicas: 3,
      storage: 'file',
    })

    for (let i = 1; i <= 5; i++) {
      const ack = await js.publish(`${streamName}.item`, `msg-${i}`)
      assert.equal(ack.seq, i)
    }

    // Start OrderedConsumer, then stop the currently connected node mid-stream to force failover
    const ordered = js.orderedConsumer(streamName, { maxResetAttempts: 15 })
    const ac = new AbortController()
    const received: number[] = []
    let failoverTriggered = false

    const consumerTask = (async () => {
      for await (const msg of ordered.consume({
        maxMessages: 10,
        expiresMs: 1_500,
        idleHeartbeatMs: 500,
        signal: ac.signal,
      })) {
        received.push(msg.seq)
        if (received.length === 5 && !failoverTriggered && CLUSTER_CONTAINERS.length >= 3) {
          failoverTriggered = true
          // Determine which container matches the currently connected server
          const currentServer = nc.getServer() ?? ''
          let targetIdx = 0
          if (currentServer.includes('14323')) targetIdx = 1
          else if (currentServer.includes('14324')) targetIdx = 2
          const targetContainer = CLUSTER_CONTAINERS[targetIdx]
          if (targetContainer !== undefined) {
            execFileSync('docker', ['stop', '-t', '1', targetContainer], { stdio: 'ignore' })
          }
          // Wait for reconnect + Raft leader availability, then publish 5 more messages
          for (let attempt = 0; attempt < 40; attempt++) {
            if (nc.isConnected() && nc.getServer() !== currentServer) break
            await sleep(250)
          }
          for (let j = 6; j <= 10; j++) {
            let published = false
            for (let retry = 0; retry < 15 && !published; retry++) {
              try {
                const ack = await js.publish(`${streamName}.item`, `msg-${j}`, { timeoutMs: 3_000 })
                assert.equal(ack.seq, j)
                published = true
              } catch {
                await sleep(300)
              }
            }
            assert.equal(published, true, `Failed to publish msg-${j} after failover`)
          }
        }
        if (received.length === 10) {
          ac.abort()
          break
        }
      }
    })()

    if (CLUSTER_CONTAINERS.length < 3) {
      // Fallback if container names were not provided
      for (let j = 6; j <= 10; j++) {
        await js.publish(`${streamName}.item`, `msg-${j}`)
      }
    }

    await consumerTask
    assert.deepEqual(received, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10])
  })
})
