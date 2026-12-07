import {
  describeClass,
  type DynamicModule,
  OnApplicationShutdown,
} from '@hyperts/di'
import { connect, type NatsConnection, type NatsConnectionOptions } from './index.ts'

export const NATS_CONNECTION = Symbol.for('hyper-nats:connection')
export const NATS_DRAIN_TIMEOUT_MS = Symbol.for('hyper-nats:drain-timeout-ms')

const DEFAULT_DRAIN_TIMEOUT_MS = 5_000

export interface NatsModuleOptions extends NatsConnectionOptions {
  readonly drainTimeoutMs?: number
}

export interface NatsModuleAsyncOptions {
  readonly inject?: readonly (symbol | string | (abstract new (...args: never[]) => unknown))[]
  readonly useFactory: (...args: readonly unknown[]) => NatsConnectionOptions | Promise<NatsConnectionOptions>
  readonly drainTimeoutMs?: number
}

export class ManagedNatsLifecycle implements OnApplicationShutdown {
  private readonly nc: NatsConnection
  private readonly drainTimeoutMs: number

  constructor(nc: NatsConnection, drainTimeoutMs = DEFAULT_DRAIN_TIMEOUT_MS) {
    this.nc = nc
    this.drainTimeoutMs = drainTimeoutMs
  }

  async onApplicationShutdown(): Promise<void> {
    if (this.nc.isClosed()) return
    let timer: ReturnType<typeof setTimeout> | undefined
    const timeout = new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(true), this.drainTimeoutMs)
    })
    const drained = this.nc.drain().then(
      () => false,
      () => true,
    )
    const timedOut = await Promise.race([drained, timeout])
    if (timer !== undefined) {
      clearTimeout(timer)
    }
    if (timedOut && !this.nc.isClosed()) {
      await this.nc.close()
    }
  }
}

describeClass(ManagedNatsLifecycle, {
  params: [NATS_CONNECTION, NATS_DRAIN_TIMEOUT_MS],
  provides: [OnApplicationShutdown],
})

export class NatsModule {
  static forRoot(options: NatsModuleOptions = {}): DynamicModule {
    const drainTimeoutMs = options.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS
    const providers: readonly unknown[] = [
      {
        provide: NATS_DRAIN_TIMEOUT_MS,
        useValue: drainTimeoutMs,
      },
      {
        provide: NATS_CONNECTION,
        useFactory: () => connect(options),
      },
      ManagedNatsLifecycle,
    ]
    return {
      module: NatsModule,
      providers,
      exports: [NATS_CONNECTION],
    }
  }

  static forRootAsync(options: NatsModuleAsyncOptions): DynamicModule {
    const drainTimeoutMs = options.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS
    const providers: readonly unknown[] = [
      {
        provide: NATS_DRAIN_TIMEOUT_MS,
        useValue: drainTimeoutMs,
      },
      {
        provide: NATS_CONNECTION,
        inject: options.inject ? options.inject.slice() : [],
        useFactory: async (...args: readonly unknown[]) => {
          const resolved = await options.useFactory(...args)
          return connect(resolved)
        },
      },
      ManagedNatsLifecycle,
    ]
    return {
      module: NatsModule,
      providers,
      exports: [NATS_CONNECTION],
    }
  }
}
