import {
  decode as schemaDecode,
  encode as schemaEncode,
  fieldOf,
  objectOf,
  type PlanOf,
  subPlan,
} from '@hyperts/schema'
import {
  type CallbackSubscription,
  ERR_SCHEMA_DECODE,
  ERR_SCHEMA_ENCODE,
  ERR_SCHEMA_INVALID_JSON,
  type NatsConnection,
  type NatsMsg,
  NatsSchemaError,
  type PublishOptions,
  type RequestOptions,
  type SubscribeOptions,
} from './index.ts'
import type { KeyValue, KvDeleteOptions, KvEntry, KvPutOptions, KvWatchOptions } from './kv/index.ts'

export interface TypedMsg<T> {
  readonly value: T
  readonly raw: NatsMsg
}

export interface TypedKvEntry<T> {
  readonly value: T
  readonly entry: KvEntry
}

function requirePlan<T>(plan: PlanOf<T> | undefined, apiName: string): PlanOf<T> {
  if (plan === undefined) {
    throw new NatsSchemaError(
      ERR_SCHEMA_ENCODE,
      `${apiName} requires an explicit PlanOf<T> argument when running without the HyperTS compiler`,
    )
  }
  return plan
}

function encodeTyped<T>(value: T, plan: PlanOf<T>): string {
  try {
    return JSON.stringify(schemaEncode(value, plan))
  } catch (err) {
    throw new NatsSchemaError(
      ERR_SCHEMA_ENCODE,
      `Schema encode failed: ${err instanceof Error ? err.message : String(err)}`,
      { cause: err },
    )
  }
}

function decodeTyped<T>(text: string, plan: PlanOf<T>): T {
  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch (err) {
    throw new NatsSchemaError(
      ERR_SCHEMA_INVALID_JSON,
      `Invalid JSON payload: ${err instanceof Error ? err.message : String(err)}`,
      { cause: err },
    )
  }
  try {
    return schemaDecode(parsed, plan)
  } catch (err) {
    throw new NatsSchemaError(
      ERR_SCHEMA_DECODE,
      `Schema decode failed: ${err instanceof Error ? err.message : String(err)}`,
      { cause: err },
    )
  }
}

export class TypedSubject<T> {
  private readonly nc: NatsConnection
  readonly subject: string
  private readonly plan: PlanOf<T>

  constructor(nc: NatsConnection, subject: string, plan: PlanOf<T>) {
    this.nc = nc
    this.subject = subject
    this.plan = plan
  }

  publish(value: T, opts?: PublishOptions): void {
    const encoded = encodeTyped(value, this.plan)
    this.nc.publish(this.subject, encoded, opts)
  }

  async *subscribe(opts?: SubscribeOptions): AsyncGenerator<TypedMsg<T>, void, undefined> {
    const sub = this.nc.subscribe(this.subject, opts)
    try {
      for await (const raw of sub) {
        const value = decodeTyped(raw.string(), this.plan)
        yield { value, raw }
      }
    } finally {
      sub.unsubscribe()
    }
  }

  subscribeCallback(
    handler: (msg: TypedMsg<T>) => void | Promise<void>,
    opts?: SubscribeOptions,
  ): CallbackSubscription {
    return this.nc.subscribeCallback(
      this.subject,
      async (raw) => {
        const value = decodeTyped(raw.string(), this.plan)
        await handler({ value, raw })
      },
      opts,
    )
  }
}

export function typedSubject<T>(
  nc: NatsConnection,
  subject: string,
  plan?: PlanOf<T>,
): TypedSubject<T> {
  return new TypedSubject(nc, subject, requirePlan(plan, 'typedSubject'))
}

export class TypedRequest<TReq, TRes> {
  private readonly nc: NatsConnection
  readonly subject: string
  private readonly reqPlan: PlanOf<TReq>
  private readonly resPlan: PlanOf<TRes>

  constructor(
    nc: NatsConnection,
    subject: string,
    reqPlan: PlanOf<TReq>,
    resPlan: PlanOf<TRes>,
  ) {
    this.nc = nc
    this.subject = subject
    this.reqPlan = reqPlan
    this.resPlan = resPlan
  }

  async request(payload: TReq, opts?: RequestOptions): Promise<TypedMsg<TRes>> {
    const encoded = encodeTyped(payload, this.reqPlan)
    const raw = await this.nc.request(this.subject, encoded, opts)
    const value = decodeTyped(raw.string(), this.resPlan)
    return { value, raw }
  }

  respond(
    handler: (req: TypedMsg<TReq>) => TRes | Promise<TRes>,
    opts?: SubscribeOptions,
  ): CallbackSubscription {
    return this.nc.subscribeCallback(
      this.subject,
      async (raw) => {
        const reqVal = decodeTyped(raw.string(), this.reqPlan)
        const resVal = await handler({ value: reqVal, raw })
        raw.respond(encodeTyped(resVal, this.resPlan))
      },
      opts,
    )
  }
}

export function typedRequest<TReq, TRes>(
  nc: NatsConnection,
  subject: string,
  plan?: PlanOf<{ readonly req: TReq; readonly res: TRes }>,
): TypedRequest<TReq, TRes> {
  const envelopePlan = requirePlan(plan, 'typedRequest')
  const obj = objectOf(envelopePlan)
  const reqField = fieldOf(obj, 'req')
  const resField = fieldOf(obj, 'res')
  const reqPlan = subPlan<TReq>(reqField)
  const resPlan = subPlan<TRes>(resField)
  return new TypedRequest(nc, subject, reqPlan, resPlan)
}

export class TypedKv<T> {
  private readonly store: KeyValue
  private readonly plan: PlanOf<T>

  constructor(store: KeyValue, plan: PlanOf<T>) {
    this.store = store
    this.plan = plan
  }

  async get(key: string): Promise<TypedKvEntry<T> | null> {
    const entry = await this.store.get(key)
    if (entry === null) return null
    const value = decodeTyped(entry.string(), this.plan)
    return { value, entry }
  }

  put(key: string, value: T, opts?: KvPutOptions): Promise<number> {
    return this.store.put(key, encodeTyped(value, this.plan), opts)
  }

  create(key: string, value: T, opts?: KvPutOptions): Promise<number> {
    return this.store.create(key, encodeTyped(value, this.plan), opts)
  }

  update(key: string, value: T, lastRevision: number, opts?: KvPutOptions): Promise<number> {
    return this.store.update(key, encodeTyped(value, this.plan), lastRevision, opts)
  }

  delete(key: string, opts?: KvDeleteOptions): Promise<number> {
    return this.store.delete(key, opts)
  }

  async *watch(filter = '>', opts?: KvWatchOptions): AsyncGenerator<TypedKvEntry<T>, void, undefined> {
    const watcher = this.store.watch(filter, { ...opts, ignoreDeletes: true })
    try {
      for await (const entry of watcher) {
        const value = decodeTyped(entry.string(), this.plan)
        yield { value, entry }
      }
    } finally {
      watcher.stop()
    }
  }
}

export function typedKv<T>(
  store: KeyValue,
  _opts?: Record<string, never>,
  plan?: PlanOf<T>,
): TypedKv<T> {
  return new TypedKv(store, requirePlan(plan, 'typedKv'))
}
