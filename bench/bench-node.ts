import { runBenchmarks } from './bench.ts'

const url = process.env.NATS_URL ?? 'nats://127.0.0.1:14222'
await runBenchmarks(url, 'hyper-nats (Node 24)')
