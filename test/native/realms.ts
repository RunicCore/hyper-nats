import { connect as tcpConnect } from '@hyperts/sys/net'
import { env, exit } from '@hyperts/sys/process'
import { build, freeze, realmLocal, serve } from '@hyperts/threads'
import { connect } from '../../src/index.ts'
import { NatsRealmHandle, type RealmNatsConfig } from '../../src/realms.ts'

const sharedCfg = freeze(
  build((): RealmNatsConfig => {
    const raw = env['NATS_URL']
    const serverUrl = raw !== undefined && raw.length > 0 ? `${raw}` : 'nats://127.0.0.1:14222'
    return {
      servers: [serverUrl],
      name: 'native-realm-worker',
    }
  }),
)

const natsHandle = realmLocal(() => new NatsRealmHandle(sharedCfg))

function sendHttpGet(port: number): Promise<string> {
  return new Promise<string>((resolve, reject) => {
    const sock = tcpConnect({ host: '127.0.0.1', port }, () => {
      sock.write('GET / HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n')
    })
    const chunks: Uint8Array[] = []
    sock.on('data', (chunk: Uint8Array | string) => {
      if (typeof chunk === 'string') {
        chunks.push(new TextEncoder().encode(chunk))
      } else {
        chunks.push(new Uint8Array(chunk))
      }
    })
    sock.on('end', () => {
      let total = 0
      for (let i = 0; i < chunks.length; i++) {
        total += chunks[i]?.length ?? 0
      }
      const merged = new Uint8Array(total)
      let offset = 0
      for (let i = 0; i < chunks.length; i++) {
        const c = chunks[i]
        if (c !== undefined) {
          merged.set(c, offset)
          offset += c.length
        }
      }
      resolve(new TextDecoder().decode(merged))
    })
    sock.on('error', (err: Error) => reject(err))
  })
}

async function main(): Promise<void> {
  const natsUrl = env.NATS_URL ?? 'nats://127.0.0.1:14222'
  const responderNc = await connect({ servers: [natsUrl], name: 'native-realms-responder' })
  const responderSub = responderNc.subscribeCallback('realms.echo', (msg) => {
    msg.respond(`pong:${msg.string()}`)
  })
  await responderNc.flush()

  const server = await serve(
    { port: 0, hostname: '127.0.0.1', realms: 4 },
    async (): Promise<Response> => {
      const nc = await natsHandle.get().connect()
      const reply = await nc.request('realms.echo', 'ping', { timeoutMs: 3_000 })
      return new Response(reply.string(), { status: 200 })
    },
  )

  try {
    const tasks: Promise<void>[] = []
    for (let i = 0; i < 16; i++) {
      tasks.push(
        sendHttpGet(server.port).then((raw) => {
          if (!raw.startsWith('HTTP/1.1 200')) {
            throw new Error(`Expected HTTP/1.1 200, got: ${raw.slice(0, 64)}`)
          }
          if (!raw.endsWith('pong:ping')) {
            throw new Error(`Expected body "pong:ping", got: ${raw}`)
          }
        }),
      )
    }
    await Promise.all(tasks)
  } finally {
    await server.close()
    await responderSub.drain()
    await responderNc.drain()
  }

  console.log('HYPER_NATS_NATIVE_REALMS_OK')
  exit(0)
}

main().catch((err) => {
  console.error('REALMS ERROR:', err)
  exit(1)
})
