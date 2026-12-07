#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/hyper-nats-conf.XXXXXX")"
CERT_DIR="$TMP_DIR/certs"
CONF_DIR="$TMP_DIR/conf"
mkdir -p "$CERT_DIR" "$CONF_DIR"

CONTAINERS=()
cleanup() {
  for c in "${CONTAINERS[@]}"; do
    docker rm -f "$c" >/dev/null 2>&1 || true
  done
  rm -rf "$TMP_DIR"
}
trap cleanup EXIT

bash "$ROOT_DIR/test/docker/gen-certs.sh" "$CERT_DIR"

echo "[run-conformance] Generating NKey & JWT credentials via hyper-nats..."
AUTH_ENV="$TMP_DIR/auth.env"
cd "$ROOT_DIR"
node --input-type=module -e '
import { writeFileSync } from "node:fs";
import { randomBytes } from "node:crypto";
import {
  NKeyPair,
  encodeSeed,
  base64UrlEncode,
  PREFIX_BYTE_OPERATOR,
  PREFIX_BYTE_ACCOUNT,
  PREFIX_BYTE_USER,
} from "./src/index.ts";

const outEnv = process.argv[1];
const credsPath = process.argv[2];

function signNatsJwt(issuerPair, claims) {
  const header = base64UrlEncode(
    new TextEncoder().encode(JSON.stringify({ typ: "JWT", alg: "ed25519-nkey" })),
  );
  const payload = base64UrlEncode(new TextEncoder().encode(JSON.stringify(claims)));
  const signingInput = `${header}.${payload}`;
  const sig = issuerPair.sign(new TextEncoder().encode(signingInput));
  return `${signingInput}.${base64UrlEncode(sig)}`;
}

// Standalone NKey user
const nkeySeed = encodeSeed(PREFIX_BYTE_USER, new Uint8Array(randomBytes(32)));
const nkeyPair = NKeyPair.fromSeed(nkeySeed);
const nkeyPub = nkeyPair.getPublicKey();

// Operator -> Account -> User JWT chain for NATS 2.11 MEMORY resolver
const opSeed = encodeSeed(PREFIX_BYTE_OPERATOR, new Uint8Array(randomBytes(32)));
const opPair = NKeyPair.fromSeed(opSeed);
const opPub = opPair.getPublicKey();

const accSeed = encodeSeed(PREFIX_BYTE_ACCOUNT, new Uint8Array(randomBytes(32)));
const accPair = NKeyPair.fromSeed(accSeed);
const accPub = accPair.getPublicKey();

const usrSeed = encodeSeed(PREFIX_BYTE_USER, new Uint8Array(randomBytes(32)));
const usrPair = NKeyPair.fromSeed(usrSeed);
const usrPub = usrPair.getPublicKey();

const iat = Math.floor(Date.now() / 1000) - 10;
const opJwt = signNatsJwt(opPair, {
  jti: "op-jti-1",
  iat,
  iss: opPub,
  name: "TEST_OP",
  sub: opPub,
  nats: { type: "operator", version: 2 },
});

const accJwt = signNatsJwt(opPair, {
  jti: "acc-jti-1",
  iat,
  iss: opPub,
  name: "TEST_ACC",
  sub: accPub,
  nats: {
    type: "account",
    version: 2,
    limits: { subs: -1, data: -1, payload: -1, conn: -1, leaf: -1 },
  },
});

const usrJwt = signNatsJwt(accPair, {
  jti: "usr-jti-1",
  iat,
  iss: accPub,
  name: "TEST_USER",
  sub: usrPub,
  nats: {
    type: "user",
    version: 2,
    pub: {},
    sub: {},
    subs: -1,
    data: -1,
    payload: -1,
  },
});

const creds = [
  "-----BEGIN NATS USER JWT-----",
  usrJwt,
  "------END NATS USER JWT------",
  "",
  "-----BEGIN USER NKEY SEED-----",
  usrSeed,
  "------END USER NKEY SEED------",
  "",
].join("\n");
writeFileSync(credsPath, creds, "utf8");

writeFileSync(
  outEnv,
  [
    `NKEY_SEED=${nkeySeed}`,
    `NKEY_PUB=${nkeyPub}`,
    `OP_JWT=${opJwt}`,
    `ACC_PUB=${accPub}`,
    `ACC_JWT=${accJwt}`,
  ].join("\n") + "\n",
  "utf8",
);
' "$AUTH_ENV" "$TMP_DIR/user.creds"

# shellcheck disable=SC1090
source "$AUTH_ENV"

# Write NATS server configs
cat > "$CONF_DIR/starttls.conf" <<'EOF'
tls {
  cert_file: "/certs/server.crt"
  key_file: "/certs/server.key"
  ca_file: "/certs/ca.crt"
}
EOF

cat > "$CONF_DIR/tlsfirst.conf" <<'EOF'
tls {
  handshake_first: true
  cert_file: "/certs/server.crt"
  key_file: "/certs/server.key"
  ca_file: "/certs/ca.crt"
}
EOF

cat > "$CONF_DIR/mtls.conf" <<'EOF'
tls {
  cert_file: "/certs/server.crt"
  key_file: "/certs/server.key"
  ca_file: "/certs/ca.crt"
  verify: true
}
EOF

cat > "$CONF_DIR/untrusted.conf" <<'EOF'
tls {
  cert_file: "/certs/untrusted-server.crt"
  key_file: "/certs/untrusted-server.key"
}
EOF

cat > "$CONF_DIR/wronghost.conf" <<'EOF'
tls {
  cert_file: "/certs/wronghost.crt"
  key_file: "/certs/wronghost.key"
  ca_file: "/certs/ca.crt"
}
EOF

cat > "$CONF_DIR/userpass.conf" <<'EOF'
authorization {
  user: "alice"
  password: "s3cr3t-password"
}
EOF

cat > "$CONF_DIR/token.conf" <<'EOF'
authorization {
  token: "tok-hyper-nats-2026"
}
EOF

cat > "$CONF_DIR/nkey.conf" <<EOF
authorization {
  users: [
    { nkey: "${NKEY_PUB}" }
  ]
}
EOF

cat > "$CONF_DIR/jwt.conf" <<EOF
operator: "${OP_JWT}"
resolver: MEMORY
resolver_preload: {
  "${ACC_PUB}": "${ACC_JWT}"
}
EOF

chmod 644 "$CONF_DIR"/*.conf

start_container() {
  local name="$1"
  local port="$2"
  local conf="$3"
  local cname="hyper-nats-conf-${name}-$$"
  CONTAINERS+=("$cname")
  docker run -d --name "$cname" \
    -p "127.0.0.1:${port}:4222" \
    -v "$CERT_DIR:/certs:ro" \
    -v "$CONF_DIR:/conf:ro" \
    nats:2.12-alpine -c "/conf/${conf}" >/dev/null
}

start_container starttls 14401 starttls.conf
start_container tlsfirst 14402 tlsfirst.conf
start_container mtls 14403 mtls.conf
start_container untrusted 14404 untrusted.conf
start_container wronghost 14405 wronghost.conf
start_container userpass 14406 userpass.conf
start_container token 14407 token.conf
start_container nkey 14408 nkey.conf
start_container jwt 14409 jwt.conf

echo "[run-conformance] Waiting for all 9 NATS containers..."
for port in 14401 14402 14403 14404 14405 14406 14407 14408 14409; do
  for _ in $(seq 1 50); do
    if bash -c "exec 3<>/dev/tcp/127.0.0.1/${port}" 2>/dev/null; then
      break
    fi
    sleep 0.1
  done
done

echo "[run-conformance] Running TLS & Auth conformance matrix..."
NATS_CONFORMANCE_LIVE=1 \
NATS_CONFORMANCE_CERT_DIR="$CERT_DIR" \
NATS_CONFORMANCE_NKEY_SEED="$NKEY_SEED" \
NATS_CONFORMANCE_CREDS_FILE="$TMP_DIR/user.creds" \
  node --test "test/conformance/tls-auth-matrix.test.ts"
