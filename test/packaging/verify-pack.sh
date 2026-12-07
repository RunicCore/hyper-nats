#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/hyper-nats-pack.XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT

cd "$ROOT_DIR"

echo "[verify-pack] Building package..."
npm run build

echo "[verify-pack] Packing tarball..."
TARBALL="$(npm pack --pack-destination "$TMP_DIR" | tail -n 1)"
if [[ ! -f "$TMP_DIR/$TARBALL" ]]; then
  echo "[verify-pack] ERROR: Tarball not found at $TMP_DIR/$TARBALL" >&2
  exit 1
fi

CONSUMER_DIR="$TMP_DIR/consumer"
PKG_DIR="$CONSUMER_DIR/node_modules/hyper-nats"
mkdir -p "$PKG_DIR"
tar -xzf "$TMP_DIR/$TARBALL" -C "$PKG_DIR" --strip-components=1

echo "[verify-pack] Checking LICENSE..."
if [[ ! -f "$PKG_DIR/LICENSE" ]]; then
  echo "[verify-pack] ERROR: LICENSE missing from unpacked package" >&2
  exit 1
fi

echo "[verify-pack] Scanning dist/**/*.d.ts for relative .ts specifiers (character scanner)..."
node -e '
import { readdirSync, readFileSync, statSync } from "node:fs";
import { join } from "node:path";

function isIdentStart(c) {
  return (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || c === 95 || c === 36;
}
function isIdentPart(c) {
  return isIdentStart(c) || (c >= 48 && c <= 57);
}
function isWs(c) {
  return c === 32 || c === 9 || c === 10 || c === 13 || c === 12;
}

function scanDts(source) {
  const bad = [];
  const len = source.length;
  let i = 0;
  let expectSpec = false;
  let pendingImport = false;
  while (i < len) {
    const ch = source.charCodeAt(i);
    if (isWs(ch)) { i++; continue; }
    if (ch === 47 && i + 1 < len && source.charCodeAt(i + 1) === 47) {
      i += 2;
      while (i < len && source.charCodeAt(i) !== 10) i++;
      continue;
    }
    if (ch === 47 && i + 1 < len && source.charCodeAt(i + 1) === 42) {
      i += 2;
      while (i + 1 < len && !(source.charCodeAt(i) === 42 && source.charCodeAt(i + 1) === 47)) i++;
      i = i + 1 < len ? i + 2 : len;
      continue;
    }
    if (ch === 39 || ch === 34) {
      const q = ch;
      const start = i + 1;
      i++;
      while (i < len) {
        const c = source.charCodeAt(i);
        if (c === 92) { i += 2; continue; }
        if (c === q) break;
        i++;
      }
      const end = i;
      if (i < len && source.charCodeAt(i) === q) i++;
      if (expectSpec) {
        const spec = source.slice(start, end);
        if ((spec.startsWith("./") || spec.startsWith("../")) && spec.endsWith(".ts") && !spec.endsWith(".d.ts")) {
          bad.push(spec);
        }
      }
      expectSpec = false;
      pendingImport = false;
      continue;
    }
    if (ch === 40 && pendingImport) {
      expectSpec = true;
      pendingImport = false;
      i++;
      continue;
    }
    if (isIdentStart(ch)) {
      const start = i;
      i++;
      while (i < len && isIdentPart(source.charCodeAt(i))) i++;
      const word = source.slice(start, i);
      if (word === "from") {
        expectSpec = true;
        pendingImport = false;
      } else if (word === "import") {
        expectSpec = true;
        pendingImport = true;
      } else {
        expectSpec = false;
        pendingImport = false;
      }
      continue;
    }
    expectSpec = false;
    pendingImport = false;
    i++;
  }
  return bad;
}

const distDir = process.argv[1];
let fileCount = 0;
const failures = [];
function walk(dir) {
  for (const name of readdirSync(dir)) {
    const full = join(dir, name);
    if (statSync(full).isDirectory()) {
      walk(full);
    } else if (name.endsWith(".d.ts")) {
      fileCount++;
      const bad = scanDts(readFileSync(full, "utf8"));
      for (const spec of bad) failures.push(full + ": " + spec);
    }
  }
}
walk(distDir);
if (fileCount === 0) {
  console.error("No .d.ts files found in " + distDir);
  process.exit(1);
}
if (failures.length > 0) {
  console.error("Found unrewritten relative .ts specifiers:\n" + failures.join("\n"));
  process.exit(1);
}
console.log("[verify-pack] Scanned " + fileCount + " .d.ts files: 0 relative .ts specifiers.");
' "$PKG_DIR/dist"

cat > "$CONSUMER_DIR/package.json" <<'EOF'
{
  "name": "hyper-nats-clean-room-consumer",
  "version": "0.0.0",
  "private": true,
  "type": "module"
}
EOF

echo "[verify-pack] Verifying Node 24 runtime ESM imports for all 5 standalone entrypoints (zero @hyperts/*)..."
if [[ -e "$CONSUMER_DIR/node_modules/@hyperts" ]]; then
  echo "[verify-pack] ERROR: @hyperts must not exist during standalone check" >&2
  exit 1
fi
(
  cd "$CONSUMER_DIR"
  node --input-type=module -e '
import * as core from "hyper-nats";
import * as js from "hyper-nats/jetstream";
import * as kv from "hyper-nats/kv";
import * as obj from "hyper-nats/obj";
import * as svc from "hyper-nats/services";

const checks = [
  ["hyper-nats.connect", typeof core.connect],
  ["hyper-nats.headers", typeof core.headers],
  ["hyper-nats/jetstream.jetstream", typeof js.jetstream],
  ["hyper-nats/jetstream.jetstreamManager", typeof js.jetstreamManager],
  ["hyper-nats/kv.createBucket", typeof kv.createBucket],
  ["hyper-nats/obj.createObjectStore", typeof obj.createObjectStore],
  ["hyper-nats/services.addService", typeof svc.addService],
];
for (const [name, kind] of checks) {
  if (kind !== "function") {
    throw new Error(`Expected function export ${name}, got ${kind}`);
  }
}
console.log("[verify-pack] All 5 standalone ESM entrypoints imported cleanly.");
'
)

echo "[verify-pack] Typechecking 5 standalone entrypoints under NodeNext (skipLibCheck: false, no allowImportingTsExtensions)..."
ln -s "$ROOT_DIR/node_modules/@types" "$CONSUMER_DIR/node_modules/@types"

cat > "$CONSUMER_DIR/core-check.ts" <<'EOF'
import {
  connect,
  headers,
  type NatsConnection,
  type NatsConnectionOptions,
  type NatsTlsVerification,
} from 'hyper-nats'
import {
  jetstream,
  jetstreamManager,
  type JetStreamClient,
  type PubAck,
} from 'hyper-nats/jetstream'
import { createBucket, type KeyValue, type KvEntry } from 'hyper-nats/kv'
import { createObjectStore, type ObjectInfo, type ObjectStore } from 'hyper-nats/obj'
import { addService, type Service, type ServiceStatsResponse } from 'hyper-nats/services'

export async function verifyCoreTypes(opts: NatsConnectionOptions): Promise<{
  nc: NatsConnection
  js: JetStreamClient
  ack: PubAck
  bucket: KeyValue
  entry: KvEntry | null
  obs: ObjectStore
  info: ObjectInfo | null
  svc: Service
  stats: ServiceStatsResponse
  mode: NatsTlsVerification
}> {
  const mode: NatsTlsVerification = 'full'
  const nc = await connect(opts)
  const h = headers()
  h.set('X-Check', '1')
  nc.publish('test.core', 'hello', { headers: h })
  const jsm = jetstreamManager(nc)
  await jsm.streams.info('TEST')
  const js = jetstream(nc)
  const ack = await js.publish('test.js', 'payload')
  const bucket = await createBucket(js, 'cfg')
  const entry = await bucket.get('k')
  const obs = await createObjectStore(js, 'blobs')
  const info = await obs.info('a.bin')
  await obs.seal()
  const svc = addService(nc, { name: 'demo', version: '1.0.0' })
  svc.reset()
  const stats = svc.stats()
  return { nc, js, ack, bucket, entry, obs, info, svc, stats, mode }
}
EOF

cat > "$CONSUMER_DIR/tsconfig.core.json" <<'EOF'
{
  "compilerOptions": {
    "target": "ES2023",
    "lib": ["ES2023", "ESNext.Disposable"],
    "module": "NodeNext",
    "moduleResolution": "NodeNext",
    "strict": true,
    "noUncheckedIndexedAccess": true,
    "skipLibCheck": false,
    "noEmit": true,
    "types": ["node"]
  },
  "include": ["core-check.ts"]
}
EOF

(cd "$CONSUMER_DIR" && "$ROOT_DIR/node_modules/.bin/tsc" -p tsconfig.core.json)
echo "[verify-pack] Core NodeNext typecheck passed."

echo "[verify-pack] Typechecking optional subpaths (./realms, ./di, ./schema) with @hyperts/{di,schema,threads}..."
mkdir -p "$CONSUMER_DIR/node_modules/@hyperts"
for pkg in di schema threads; do
  if [[ -e "$ROOT_DIR/node_modules/@hyperts/$pkg" ]]; then
    ln -s "$ROOT_DIR/node_modules/@hyperts/$pkg" "$CONSUMER_DIR/node_modules/@hyperts/$pkg"
  else
    echo "[verify-pack] ERROR: Missing @hyperts/$pkg in $ROOT_DIR/node_modules/@hyperts" >&2
    exit 1
  fi
done

cat > "$CONSUMER_DIR/subpaths-check.ts" <<'EOF'
import type { PlanOf } from '@hyperts/schema'
import { type NatsConnection } from 'hyper-nats'
import { type KeyValue } from 'hyper-nats/kv'
import { ManagedNatsLifecycle, NATS_CONNECTION, NatsModule } from 'hyper-nats/di'
import { NatsRealmHandle, type RealmNatsConfig } from 'hyper-nats/realms'
import { typedKv, typedRequest, typedSubject } from 'hyper-nats/schema'

interface Item {
  readonly id: string
}

export function verifySubpathTypes(
  nc: NatsConnection,
  store: KeyValue,
  itemPlan: PlanOf<Item>,
  rpcPlan: PlanOf<{ readonly req: Item; readonly res: Item }>,
): void {
  const cfg: RealmNatsConfig = { servers: ['nats://127.0.0.1:4222'], name: 'realm-check' }
  const handle = new NatsRealmHandle(cfg)
  void handle.getConnection()

  const mod = NatsModule.forRoot({ servers: ['nats://127.0.0.1:4222'] })
  const lifecycle = new ManagedNatsLifecycle(nc, 1000)
  void mod
  void lifecycle
  void NATS_CONNECTION

  const sub = typedSubject<Item>(nc, 'items.new', itemPlan)
  const rpc = typedRequest<Item, Item>(nc, 'items.echo', rpcPlan)
  const tkv = typedKv<Item>(store, itemPlan)
  void sub
  void rpc
  void tkv
}
EOF

cat > "$CONSUMER_DIR/tsconfig.subpaths.json" <<'EOF'
{
  "compilerOptions": {
    "target": "ES2023",
    "lib": ["ES2023", "ESNext.Disposable"],
    "module": "NodeNext",
    "moduleResolution": "NodeNext",
    "strict": true,
    "noUncheckedIndexedAccess": true,
    "allowImportingTsExtensions": true,
    "skipLibCheck": true,
    "noEmit": true,
    "types": ["node"]
  },
  "include": ["subpaths-check.ts"]
}
EOF

(cd "$CONSUMER_DIR" && "$ROOT_DIR/node_modules/.bin/tsc" -p tsconfig.subpaths.json)
echo "[verify-pack] Subpaths NodeNext typecheck passed."
echo "[verify-pack] ALL PACKAGING CHECKS PASSED."
