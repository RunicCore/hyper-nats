import {
  fieldOf,
  prepare,
  runDecode,
  runEncode,
  subPlan,
  type PlanOf,
  type Program,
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

function encodeTyped<T>(value: T, program: Program): string {
  const res = runEncode(program, value)
  if ('issues' in res) {
    throw new NatsSchemaError(
      ERR_SCHEMA_ENCODE,
      `Schema encode failed: ${res.issues.map((i) => i.code).join(', ')}`,
    )
  }
  return JSON.stringify(res.value)
}

function decodeTyped<T>(text: string, program: Program): T {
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
  const res = runDecode<T>(program, parsed)
  if ('issues' in res) {
    throw new NatsSchemaError(
      ERR_SCHEMA_DECODE,
      `Schema decode failed: ${res.issues.map((i) => i.code).join(', ')}`,
    )
  }
  return res.value
}

export class TypedSubject<T> {
  private readonly nc: NatsConnection
  readonly subject: string
  private readonly program: Program

  constructor(nc: NatsConnection, subject: string, plan: PlanOf<T>) {
    this.nc = nc
    this.subject = subject
    this.program = prepare(plan)
  }

  publish(value: T, opts?: PublishOptions): void {
    const encoded = encodeTyped(value, this.program)
    this.nc.publish(this.subject, encoded, opts)
  }

  subscribe(opts?: SubscribeOptions): AsyncGenerator<TypedMsg<T>, void, undefined> {
    const sub = this.nc.subscribe(this.subject, opts)
    const program = this.program
    return (async function* () {
      try {
        for await (const raw of sub) {
          const value = decodeTyped<T>(raw.string(), program)
          yield { value, raw }
        }
      } finally {
        sub.unsubscribe()
      }
    })()
  }

  subscribeCallback(
    handler: (msg: TypedMsg<T>) => void | Promise<void>,
    opts?: SubscribeOptions,
  ): CallbackSubscription {
    return this.nc.subscribeCallback(
      this.subject,
      async (raw) => {
        const value = decodeTyped<T>(raw.string(), this.program)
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
  private readonly reqProgram: Program
  private readonly resProgram: Program

  constructor(
    nc: NatsConnection,
    subject: string,
    reqPlan: PlanOf<TReq>,
    resPlan: PlanOf<TRes>,
  ) {
    this.nc = nc
    this.subject = subject
    this.reqProgram = prepare(reqPlan)
    this.resProgram = prepare(resPlan)
  }

  async request(payload: TReq, opts?: RequestOptions): Promise<TypedMsg<TRes>> {
    const encoded = encodeTyped(payload, this.reqProgram)
    const raw = await this.nc.request(this.subject, encoded, opts)
    const value = decodeTyped<TRes>(raw.string(), this.resProgram)
    return { value, raw }
  }

  respond(
    handler: (req: TypedMsg<TReq>) => TRes | Promise<TRes>,
    opts?: SubscribeOptions,
  ): CallbackSubscription {
    return this.nc.subscribeCallback(
      this.subject,
      async (raw) => {
        const reqVal = decodeTyped<TReq>(raw.string(), this.reqProgram)
        const resVal = await handler({ value: reqVal, raw })
        raw.respond(encodeTyped(resVal, this.resProgram))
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
  const reqField = fieldOf(envelopePlan.defs, envelopePlan.root, 'req')
  const resField = fieldOf(envelopePlan.defs, envelopePlan.root, 'res')
  if (reqField === undefined || resField === undefined) {
    throw new NatsSchemaError(
      ERR_SCHEMA_ENCODE,
      'typedRequest envelope plan must be an object with "req" and "res" fields',
    )
  }
  const reqPlan: PlanOf<TReq> = subPlan(envelopePlan, reqField.plan)
  const resPlan: PlanOf<TRes> = subPlan(envelopePlan, resField.plan)
  return new TypedRequest(nc, subject, reqPlan, resPlan)
}

export class TypedKv<T> {
  private readonly store: KeyValue
  private readonly program: Program

  constructor(store: KeyValue, plan: PlanOf<T>) {
    this.store = store
    this.program = prepare(plan)
  }

  async get(key: string): Promise<TypedKvEntry<T> | null> {
    const entry = await this.store.get(key)
    if (entry === null) return null
    const value = decodeTyped<T>(entry.string(), this.program)
    return { value, entry }
  }

  put(key: string, value: T, opts?: KvPutOptions): Promise<number> {
    return this.store.put(key, encodeTyped(value, this.program), opts)
  }

  create(key: string, value: T, opts?: KvPutOptions): Promise<number> {
    return this.store.create(key, encodeTyped(value, this.program), opts)
  }

  update(key: string, value: T, lastRevision: number, opts?: KvPutOptions): Promise<number> {
    return this.store.update(key, encodeTyped(value, this.program), lastRevision, opts)
  }

  delete(key: string, opts?: KvDeleteOptions): Promise<number> {
    return this.store.delete(key, opts)
  }

  async *watch(filter = '>', opts?: KvWatchOptions): AsyncGenerator<TypedKvEntry<T>, void, undefined> {
    const watcher = this.store.watch(filter, { ...opts, ignoreDeletes: true })
    try {
      for await (const entry of watcher) {
        const value = decodeTyped<T>(entry.string(), this.program)
        yield { value, entry }
      }
    } finally {
      watcher.stop()
    }
  }
}

export function typedKv<T>(
  store: KeyValue,
  plan?: PlanOf<T>,
): TypedKv<T> {
  return new TypedKv(store, requirePlan(plan, 'typedKv'))
}
