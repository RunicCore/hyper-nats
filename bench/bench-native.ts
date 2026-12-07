import { env, exit } from '@hyperts/sys/process'
import { runBenchmarks } from './bench.ts'

async function main(): Promise<void> {
  const url = env.NATS_URL ?? 'nats://127.0.0.1:14222'
  await runBenchmarks(url, 'hyper-nats (HyperTS Native)')
  exit(0)
}

main().catch((err) => {
  console.error('BENCH NATIVE ERROR:', err)
  exit(1)
})
