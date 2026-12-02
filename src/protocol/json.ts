export function toJsonMap(val: unknown): Map<string, unknown> | null {
  if (typeof val !== 'object' || val === null || Array.isArray(val)) {
    return null
  }
  const entries = Object.entries(val)
  const map = new Map<string, unknown>()
  for (let i = 0; i < entries.length; i++) {
    const pair = entries[i]
    if (pair !== undefined) {
      map.set(pair[0], pair[1])
    }
  }
  return map
}

export function parseJsonObject(text: string): Map<string, unknown> | null {
  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch {
    return null
  }
  return toJsonMap(parsed)
}

export function readString(map: Map<string, unknown>, key: string): string | undefined {
  const val = map.get(key)
  return typeof val === 'string' ? val : undefined
}

export function readNumber(map: Map<string, unknown>, key: string): number | undefined {
  const val = map.get(key)
  return typeof val === 'number' && Number.isFinite(val) ? val : undefined
}

export function readBoolean(map: Map<string, unknown>, key: string): boolean | undefined {
  const val = map.get(key)
  return typeof val === 'boolean' ? val : undefined
}

export function readStringArray(map: Map<string, unknown>, key: string): string[] | undefined {
  const val = map.get(key)
  if (!Array.isArray(val)) {
    return undefined
  }
  const out: string[] = []
  for (let i = 0; i < val.length; i++) {
    const item: unknown = val[i]
    if (typeof item !== 'string') {
      return undefined
    }
    out.push(item)
  }
  return out
}

export function readObjectMap(map: Map<string, unknown>, key: string): Map<string, unknown> | undefined {
  const val = map.get(key)
  const sub = toJsonMap(val)
  return sub ?? undefined
}

export function readStringRecord(
  map: Map<string, unknown>,
  key: string,
): Map<string, string> | undefined {
  const sub = readObjectMap(map, key)
  if (sub === undefined) {
    return undefined
  }
  const out = new Map<string, string>()
  for (const [k, v] of sub.entries()) {
    if (typeof v === 'string') {
      out.set(k, v)
    }
  }
  return out
}

export function readArray(map: Map<string, unknown>, key: string): unknown[] | undefined {
  const val = map.get(key)
  return Array.isArray(val) ? val : undefined
}
