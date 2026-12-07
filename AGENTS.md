# hyper-nats: agent rules

`hyper-nats` is a full-featured NATS 2.11+, JetStream, Key-Value, Object Store, and Services client written in strict TypeScript for Node.js 24+ and native TypeScript runtimes, with zero runtime npm dependencies.

## Hard constraints

- **Strict TypeScript only:** Zero `any`, zero `as T` casts, zero `enum`, zero `namespace`, zero `Proxy`, zero decorators, and zero non-null assertions (`!`).
- **Dual typecheck & standalone Node build:** `tsconfig.json`, `tsconfig.node.json`, and `tsconfig.build.json` (standalone `dist/` build across all 5 core/JetStream/KV/Obj/Services entrypoints with zero optional peer packages) must all pass with zero errors.
- **Zero module-level mutable state in core (`src/` outside subpaths):** No module-level `let` bindings and no module-level heap constants (`Uint8Array`, `Map`, `Set`, object/array literals). Parsers, NUID generators, buffers, and timers live on instances.
- **Pay only for what you reach:** Core (`.`), `./jetstream`, `./kv`, `./obj`, and `./services` import zero symbols from optional peer packages. Optional integrations live strictly under `./realms`, `./di`, and `./schema` as optional `peerDependencies`.
- **No ad-hoc regexes for structured syntax:** Wire lines, `NATS/1.0` headers, subjects, queue groups, KV keys, service names, server URLs, and `.creds` blocks use character-by-character scanners.
- **Day-1 hot path:** Zero-copy in-place control-line and `NATS/1.0` header parsing (owned `buf.slice()` only for delivered `Msg.data` payloads), synchronous frame dispatch inside `onSocketData` (zero per-message Promises on buffered chunks), strict framing-vs-application error separation, `closing`/`draining` race guards, and `AbortSignal` racing with `{ once: true }` cleanup.
- **Host imports:** Import host capabilities only via package `#` subpaths (`#net`, `#tls`, `#crypto`, `#buffer`, `#simd`), never directly from `node:*` in shared files.

## Commands

- `npm run build` — standalone Node `dist/` ESM JS + `.d.ts` build across all 5 standalone entrypoints.
- `npm run typecheck` — strict typecheck (`tsconfig.json` and `tsconfig.node.json`).
- `npm test` — unit tests under Node 24.
- `npm run test:conformance` — offline RFC 8032/NKeys, 1-byte TCP fragmentation fuzz, header, and subject conformance suite.
- `npm run test:integration` — Docker NATS 2.11+ standalone and 3-node JetStream cluster suites.

## Worktrees

- Work on a branch in a git worktree under `.worktrees/<name>`. Keep `main` clean.
