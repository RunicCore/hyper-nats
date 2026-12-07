import { createHash } from '#crypto'
import { base64UrlEncode } from '../auth/nkeys.ts'
import {
  ERR_INVALID_CONFIG,
  ERR_OBJECT_NOT_FOUND,
  NatsObjectError,
  NatsObjectIntegrityError,
} from '../errors.ts'
import type {
  JetStreamClient,
  StreamConfig,
  StreamInfo,
} from '../jetstream/index.ts'
import { MsgHeaders } from '../protocol/headers.ts'
import {
  parseJsonObject,
  readBoolean,
  readNumber,
  readObjectMap,
  readString,
} from '../protocol/json.ts'
import { validateKvBucket } from '../protocol/scanner.ts'

const DEFAULT_CHUNK_SIZE = 131_072 // 128 KiB
const MAX_LINK_HOPS = 8

export type ObjectHeaders = Readonly<Record<string, readonly string[]>>

export interface ObjectLink {
  readonly bucket: string
  readonly name?: string
}

export interface ObjectMetaOptions {
  readonly link?: ObjectLink
  readonly max_chunk_size?: number
}

export interface ObjectMeta {
  readonly name: string
  readonly description?: string
  readonly headers?: ObjectHeaders
  readonly options?: ObjectMetaOptions
}

export interface ObjectInfo {
  readonly bucket: string
  readonly name: string
  readonly description?: string
  readonly headers?: ObjectHeaders
  readonly nuid: string
  readonly size: number
  readonly chunks: number
  readonly digest: string
  readonly deleted: boolean
  readonly mtime: string
  readonly options?: ObjectMetaOptions
}

export interface ObjectStoreOptions {
  readonly description?: string
  readonly maxBytes?: number
  readonly ttlMs?: number
  readonly replicas?: number
  readonly storage?: 'file' | 'memory'
}

function encodeObjectName(name: string): string {
  return base64UrlEncode(new TextEncoder().encode(name))
}

function normalizeSha256Digest(digest: string): string {
  const prefix = 'SHA-256='
  let raw = digest.startsWith(prefix) ? digest.slice(prefix.length) : digest
  while (raw.endsWith('=')) {
    raw = raw.slice(0, -1)
  }
  return raw
}

function parseObjectHeaders(map: Map<string, unknown>): ObjectHeaders | undefined {
  const hdrsMap = readObjectMap(map, 'headers')
  if (hdrsMap === undefined) return undefined
  const out: Record<string, readonly string[]> = {}
  let count = 0
  for (const [k, v] of hdrsMap.entries()) {
    if (Array.isArray(v)) {
      const vals: string[] = []
      for (let i = 0; i < v.length; i++) {
        const item: unknown = v[i]
        if (typeof item === 'string') vals.push(item)
      }
      out[k] = vals
      count++
    } else if (typeof v === 'string') {
      out[k] = [v]
      count++
    }
  }
  return count > 0 ? out : undefined
}

function parseObjectInfoStrict(bucket: string, text: string): ObjectInfo | null {
  const map = parseJsonObject(text)
  if (map === null) return null
  const name = readString(map, 'name')
  const nuid = readString(map, 'nuid')
  if (name === undefined || nuid === undefined) return null
  const optsMap = readObjectMap(map, 'options')
  let options: ObjectMetaOptions | undefined
  if (optsMap !== undefined) {
    const linkMap = readObjectMap(optsMap, 'link')
    let link: ObjectLink | undefined
    if (linkMap !== undefined) {
      const linkBucket = readString(linkMap, 'bucket')
      if (linkBucket !== undefined) {
        link = { bucket: linkBucket, name: readString(linkMap, 'name') }
      }
    }
    options = {
      link,
      max_chunk_size: readNumber(optsMap, 'max_chunk_size'),
    }
  }
  const hdrs = parseObjectHeaders(map)
  return {
    bucket: readString(map, 'bucket') ?? bucket,
    name,
    description: readString(map, 'description'),
    headers: hdrs,
    nuid,
    size: readNumber(map, 'size') ?? 0,
    chunks: readNumber(map, 'chunks') ?? 0,
    digest: readString(map, 'digest') ?? '',
    deleted: readBoolean(map, 'deleted') ?? false,
    mtime: readString(map, 'mtime') ?? '',
    options,
  }
}

export class ObjectStore {
  readonly bucket: string
  readonly streamName: string
  private readonly js: JetStreamClient

  constructor(js: JetStreamClient, bucket: string) {
    validateKvBucket(bucket)
    this.js = js
    this.bucket = bucket
    this.streamName = `OBJ_${bucket}`
  }

  private metaSubject(name: string): string {
    return `$O.${this.bucket}.M.${encodeObjectName(name)}`
  }

  private chunkSubject(nuid: string): string {
    return `$O.${this.bucket}.C.${nuid}`
  }

  /**
   * Reads object metadata without dereferencing links.
   */
  async rawInfo(name: string, includeDeleted = false): Promise<ObjectInfo | null> {
    const dm = await this.js.directGet(this.streamName, {
      last_by_subj: this.metaSubject(name),
    })
    if (dm === null) return null
    const text = new TextDecoder('utf-8', { fatal: false, ignoreBOM: false }).decode(dm.data)
    const parsed = parseObjectInfoStrict(this.bucket, text)
    if (parsed === null) return null
    if (parsed.deleted && !includeDeleted) return null
    return parsed
  }

  async info(name: string, includeDeleted = false): Promise<ObjectInfo | null> {
    return this.resolveInfo(name, includeDeleted, 0)
  }

  private async resolveInfo(
    name: string,
    includeDeleted: boolean,
    hops: number,
  ): Promise<ObjectInfo | null> {
    if (hops > MAX_LINK_HOPS) {
      throw new NatsObjectError(
        ERR_OBJECT_NOT_FOUND,
        `Object link cycle detected for "${name}" (exceeded ${MAX_LINK_HOPS} hops)`,
      )
    }
    const parsed = await this.rawInfo(name, includeDeleted)
    if (parsed === null) return null
    const link = parsed.options?.link
    if (link !== undefined && link.name !== undefined) {
      const targetStore =
        link.bucket === this.bucket ? this : new ObjectStore(this.js, link.bucket)
      return targetStore.resolveInfo(link.name, includeDeleted, hops + 1)
    }
    return parsed
  }

  async put(
    meta: ObjectMeta,
    data: Uint8Array | AsyncIterable<Uint8Array>,
  ): Promise<ObjectInfo> {
    const existing = await this.rawInfo(meta.name, false)
    const nuid = this.js.connection.nextNuid()
    const chunkSize = meta.options?.max_chunk_size ?? DEFAULT_CHUNK_SIZE
    const hash = createHash('sha256')
    let totalSize = 0
    let chunkCount = 0

    try {
      if (data instanceof Uint8Array) {
        let offset = 0
        while (offset < data.length) {
          const end = Math.min(offset + chunkSize, data.length)
          const slice = data.subarray(offset, end)
          hash.update(slice)
          await this.js.publish(this.chunkSubject(nuid), slice)
          totalSize += slice.length
          chunkCount++
          offset = end
        }
      } else {
        for await (const part of data) {
          let offset = 0
          while (offset < part.length) {
            const end = Math.min(offset + chunkSize, part.length)
            const slice = part.subarray(offset, end)
            hash.update(slice)
            await this.js.publish(this.chunkSubject(nuid), slice)
            totalSize += slice.length
            chunkCount++
            offset = end
          }
        }
      }

      const digestBytes = hash.digest()
      const digestArr = new Uint8Array(digestBytes.length)
      digestArr.set(digestBytes)
      const digest = `SHA-256=${base64UrlEncode(digestArr)}`
      const mtime = new Date().toISOString()

      const info: ObjectInfo = {
        bucket: this.bucket,
        name: meta.name,
        description: meta.description,
        headers: meta.headers,
        nuid,
        size: totalSize,
        chunks: chunkCount,
        digest,
        deleted: false,
        mtime,
        options: meta.options,
      }

      const hdrs = new MsgHeaders()
      hdrs.set('Nats-Rollup', 'sub')
      await this.js.publish(this.metaSubject(meta.name), JSON.stringify(info), {
        headers: hdrs,
      })

      // Purge old chunks ONLY when replacing a real object (never a link)
      if (
        existing !== null &&
        existing.options?.link === undefined &&
        existing.chunks > 0 &&
        existing.nuid !== nuid
      ) {
        await this.js.manager.streams.purge(this.streamName, {
          filter: this.chunkSubject(existing.nuid),
        })
      }

      return info
    } catch (err) {
      // Clean up orphaned chunks on failure
      if (chunkCount > 0) {
        try {
          await this.js.manager.streams.purge(this.streamName, {
            filter: this.chunkSubject(nuid),
          })
        } catch {
          // Best-effort cleanup
        }
      }
      throw err
    }
  }

  async *get(name: string): AsyncGenerator<Uint8Array, void, undefined> {
    const info = await this.info(name, false)
    if (info === null) {
      throw new NatsObjectError(
        ERR_OBJECT_NOT_FOUND,
        `Object "${name}" not found in bucket "${this.bucket}"`,
      )
    }
    const targetStream = `OBJ_${info.bucket}`
    const expectedDigest = normalizeSha256Digest(info.digest)
    const hash = createHash('sha256')

    // Short-circuit immediately on 0-chunk objects (ADR-20)
    if (info.chunks === 0) {
      const digestBytes = hash.digest()
      const digestArr = new Uint8Array(digestBytes.length)
      digestArr.set(digestBytes)
      const actualDigest = base64UrlEncode(digestArr)
      if (expectedDigest.length > 0 && actualDigest !== expectedDigest) {
        throw new NatsObjectIntegrityError(expectedDigest, actualDigest)
      }
      return
    }

    const chunkSubj = `$O.${info.bucket}.C.${info.nuid}`
    let received = 0
    for await (const dm of this.js.manager.streams.directGetBatch(targetStream, {
      seq: 1,
      next_by_subj: chunkSubj,
      batch: info.chunks,
    })) {
      if (dm.subject !== chunkSubj) continue
      hash.update(dm.data)
      received++
      yield dm.data
      if (received >= info.chunks) break
    }

    if (received !== info.chunks) {
      throw new NatsObjectIntegrityError(
        String(info.chunks),
        String(received),
        `Object "${name}" chunk count mismatch: expected ${info.chunks}, received ${received}`,
      )
    }

    const digestBytes = hash.digest()
    const digestArr = new Uint8Array(digestBytes.length)
    digestArr.set(digestBytes)
    const actualDigest = base64UrlEncode(digestArr)
    if (expectedDigest.length > 0 && actualDigest !== expectedDigest) {
      throw new NatsObjectIntegrityError(expectedDigest, actualDigest)
    }
  }

  async getBytes(name: string): Promise<Uint8Array> {
    const chunks: Uint8Array[] = []
    let total = 0
    for await (const chunk of this.get(name)) {
      chunks.push(chunk)
      total += chunk.length
    }
    const out = new Uint8Array(total)
    let offset = 0
    for (let i = 0; i < chunks.length; i++) {
      const c = chunks[i]
      if (c !== undefined) {
        out.set(c, offset)
        offset += c.length
      }
    }
    return out
  }

  async delete(name: string): Promise<void> {
    const existing = await this.rawInfo(name, false)
    if (existing === null) {
      throw new NatsObjectError(
        ERR_OBJECT_NOT_FOUND,
        `Object "${name}" not found in bucket "${this.bucket}"`,
      )
    }
    const tombstone: ObjectInfo = {
      bucket: this.bucket,
      name,
      description: existing.description,
      nuid: existing.nuid,
      size: 0,
      chunks: 0,
      digest: '',
      deleted: true,
      mtime: new Date().toISOString(),
    }
    const hdrs = new MsgHeaders()
    hdrs.set('Nats-Rollup', 'sub')
    await this.js.publish(this.metaSubject(name), JSON.stringify(tombstone), {
      headers: hdrs,
    })
    if (existing.options?.link === undefined && existing.chunks > 0) {
      await this.js.manager.streams.purge(this.streamName, {
        filter: this.chunkSubject(existing.nuid),
      })
    }
  }

  async list(): Promise<ObjectInfo[]> {
    const out: ObjectInfo[] = []
    const decoder = new TextDecoder('utf-8', { fatal: false, ignoreBOM: false })
    for await (const dm of this.js.manager.streams.directGetBatch(this.streamName, {
      multi_last: [`$O.${this.bucket}.M.>`],
    })) {
      const parsed = parseObjectInfoStrict(this.bucket, decoder.decode(dm.data))
      if (parsed !== null && !parsed.deleted) {
        out.push(parsed)
      }
    }
    return out
  }

  async addLink(name: string, target: ObjectInfo): Promise<ObjectInfo> {
    if (target.deleted) {
      throw new NatsObjectError(
        ERR_OBJECT_NOT_FOUND,
        `Cannot link "${name}" to deleted object "${target.name}"`,
      )
    }
    if (target.options?.link !== undefined) {
      throw new NatsObjectError(
        ERR_INVALID_CONFIG,
        `Cannot link "${name}" to another link "${target.name}"`,
      )
    }
    const info: ObjectInfo = {
      bucket: this.bucket,
      name,
      nuid: this.js.connection.nextNuid(),
      size: 0,
      chunks: 0,
      digest: '',
      deleted: false,
      mtime: new Date().toISOString(),
      options: {
        link: { bucket: target.bucket, name: target.name },
      },
    }
    const hdrs = new MsgHeaders()
    hdrs.set('Nats-Rollup', 'sub')
    await this.js.publish(this.metaSubject(name), JSON.stringify(info), { headers: hdrs })
    return info
  }

  async addBucketLink(name: string, targetBucket: string): Promise<ObjectInfo> {
    validateKvBucket(targetBucket)
    const info: ObjectInfo = {
      bucket: this.bucket,
      name,
      nuid: this.js.connection.nextNuid(),
      size: 0,
      chunks: 0,
      digest: '',
      deleted: false,
      mtime: new Date().toISOString(),
      options: {
        link: { bucket: targetBucket },
      },
    }
    const hdrs = new MsgHeaders()
    hdrs.set('Nats-Rollup', 'sub')
    await this.js.publish(this.metaSubject(name), JSON.stringify(info), { headers: hdrs })
    return info
  }

  async seal(): Promise<StreamInfo> {
    const current = await this.status()
    return this.js.manager.streams.update(this.streamName, {
      ...current.config,
      sealed: true,
      deny_delete: true,
      deny_purge: true,
      allow_rollup_hdrs: false,
    })
  }

  status(): Promise<StreamInfo> {
    return this.js.manager.streams.info(this.streamName)
  }

  [Symbol.asyncDispose](): Promise<void> {
    return Promise.resolve()
  }
}

export function objectStore(js: JetStreamClient, bucket: string): ObjectStore {
  return new ObjectStore(js, bucket)
}

export async function createObjectStore(
  js: JetStreamClient,
  bucket: string,
  opts: ObjectStoreOptions = {},
): Promise<ObjectStore> {
  validateKvBucket(bucket)
  const config: StreamConfig = {
    name: `OBJ_${bucket}`,
    description: opts.description,
    subjects: [`$O.${bucket}.C.>`, `$O.${bucket}.M.>`],
    max_age: opts.ttlMs !== undefined ? opts.ttlMs * 1_000_000 : undefined,
    max_bytes: opts.maxBytes,
    num_replicas: opts.replicas ?? 1,
    storage: opts.storage ?? 'file',
    allow_direct: true,
    allow_rollup_hdrs: true,
  }
  await js.manager.streams.add(config)
  return new ObjectStore(js, bucket)
}

export function deleteObjectStore(js: JetStreamClient, bucket: string): Promise<boolean> {
  validateKvBucket(bucket)
  return js.manager.streams.delete(`OBJ_${bucket}`)
}
