import { readdirSync, readFileSync, statSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'

function isIdentStart(code) {
  return (
    (code >= 65 && code <= 90) ||
    (code >= 97 && code <= 122) ||
    code === 95 ||
    code === 36
  )
}

function isIdentPart(code) {
  return isIdentStart(code) || (code >= 48 && code <= 57)
}

function isWhitespace(code) {
  return code === 32 || code === 9 || code === 10 || code === 13 || code === 12
}

/**
 * Character-level lexical scanner that rewrites relative `.ts` module specifiers
 * following `from` or `import` (including `import('...')`) to `.js` in emitted `.d.ts` files.
 */
export function rewriteDtsSpecifiers(source) {
  const len = source.length
  let out = ''
  let lastCopy = 0
  let i = 0

  // Track last significant token: 'from' | 'import' | 'import_paren' | 'other'
  let expectSpecifier = false
  let pendingImport = false

  while (i < len) {
    const ch = source.charCodeAt(i)

    // Skip whitespace
    if (isWhitespace(ch)) {
      i++
      continue
    }

    // Line comment: // ... \n
    if (ch === 47 && i + 1 < len && source.charCodeAt(i + 1) === 47) {
      i += 2
      while (i < len && source.charCodeAt(i) !== 10) {
        i++
      }
      continue
    }

    // Block comment: /* ... */
    if (ch === 47 && i + 1 < len && source.charCodeAt(i + 1) === 42) {
      i += 2
      while (i + 1 < len && !(source.charCodeAt(i) === 42 && source.charCodeAt(i + 1) === 47)) {
        i++
      }
      i = i + 1 < len ? i + 2 : len
      continue
    }

    // String literal: '...' or "..."
    if (ch === 39 || ch === 34) {
      const quote = ch
      const strStart = i + 1
      i++
      while (i < len) {
        const c = source.charCodeAt(i)
        if (c === 92) {
          i += 2
          continue
        }
        if (c === quote) {
          break
        }
        i++
      }
      const strEnd = i
      if (i < len && source.charCodeAt(i) === quote) {
        i++
      }

      if (expectSpecifier) {
        const spec = source.slice(strStart, strEnd)
        if (
          (spec.startsWith('./') || spec.startsWith('../')) &&
          spec.endsWith('.ts') &&
          !spec.endsWith('.d.ts')
        ) {
          out += source.slice(lastCopy, strEnd - 3) + '.js'
          lastCopy = strEnd
        }
      }
      expectSpecifier = false
      pendingImport = false
      continue
    }

    // Open paren after `import` -> `import('...')`
    if (ch === 40 && pendingImport) {
      expectSpecifier = true
      pendingImport = false
      i++
      continue
    }

    // Identifier / keyword
    if (isIdentStart(ch)) {
      const idStart = i
      i++
      while (i < len && isIdentPart(source.charCodeAt(i))) {
        i++
      }
      const word = source.slice(idStart, i)
      if (word === 'from') {
        expectSpecifier = true
        pendingImport = false
      } else if (word === 'import') {
        expectSpecifier = true
        pendingImport = true
      } else {
        expectSpecifier = false
        pendingImport = false
      }
      continue
    }

    // Any other punctuation resets expectation
    expectSpecifier = false
    pendingImport = false
    i++
  }

  if (lastCopy === 0) {
    return source
  }
  return out + source.slice(lastCopy)
}

function walkAndFix(dir) {
  let entries
  try {
    entries = readdirSync(dir)
  } catch {
    return 0
  }
  let changed = 0
  for (let i = 0; i < entries.length; i++) {
    const name = entries[i]
    const fullPath = join(dir, name)
    const st = statSync(fullPath)
    if (st.isDirectory()) {
      changed += walkAndFix(fullPath)
    } else if (name.endsWith('.d.ts')) {
      const orig = readFileSync(fullPath, 'utf8')
      const next = rewriteDtsSpecifiers(orig)
      if (next !== orig) {
        writeFileSync(fullPath, next, 'utf8')
        changed++
      }
    }
  }
  return changed
}

const isMain =
  typeof process !== 'undefined' &&
  Array.isArray(process.argv) &&
  typeof process.argv[1] === 'string' &&
  process.argv[1].endsWith('fix-dts-extensions.mjs')

if (isMain) {
  const targetDir = process.argv[2] ?? 'dist'
  walkAndFix(targetDir)
}
