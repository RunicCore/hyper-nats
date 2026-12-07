#!/usr/bin/env bash
set -euo pipefail

OUT_DIR="${1:-$(cd "$(dirname "$0")" && pwd)/certs}"
mkdir -p "$OUT_DIR"

echo "[gen-certs] Generating TLS test certificates in $OUT_DIR..."

# 1. Trusted Root CA
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/ca.key" \
  -out "$OUT_DIR/ca.crt" \
  -days 30 \
  -subj "/CN=hyper-nats-test-ca" 2>/dev/null

# 2. Valid server cert (SAN: DNS:localhost, IP:127.0.0.1, IP:::1)
cat > "$OUT_DIR/server.ext" <<'EOF'
authorityKeyIdentifier=keyid,issuer
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:localhost,IP:127.0.0.1,IP:::1
EOF

openssl req -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/server.key" \
  -out "$OUT_DIR/server.csr" \
  -subj "/CN=localhost" 2>/dev/null

openssl x509 -req \
  -in "$OUT_DIR/server.csr" \
  -CA "$OUT_DIR/ca.crt" \
  -CAkey "$OUT_DIR/ca.key" \
  -CAcreateserial \
  -out "$OUT_DIR/server.crt" \
  -days 30 \
  -extfile "$OUT_DIR/server.ext" 2>/dev/null

# 3. Wrong-host server cert (signed by trusted CA, but SAN is wrong.example.test)
cat > "$OUT_DIR/wronghost.ext" <<'EOF'
authorityKeyIdentifier=keyid,issuer
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=serverAuth
subjectAltName=DNS:wrong.example.test
EOF

openssl req -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/wronghost.key" \
  -out "$OUT_DIR/wronghost.csr" \
  -subj "/CN=wrong.example.test" 2>/dev/null

openssl x509 -req \
  -in "$OUT_DIR/wronghost.csr" \
  -CA "$OUT_DIR/ca.crt" \
  -CAkey "$OUT_DIR/ca.key" \
  -CAcreateserial \
  -out "$OUT_DIR/wronghost.crt" \
  -days 30 \
  -extfile "$OUT_DIR/wronghost.ext" 2>/dev/null

# 4. Untrusted CA + server cert signed by untrusted CA
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/untrusted-ca.key" \
  -out "$OUT_DIR/untrusted-ca.crt" \
  -days 30 \
  -subj "/CN=hyper-nats-untrusted-ca" 2>/dev/null

openssl req -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/untrusted-server.key" \
  -out "$OUT_DIR/untrusted-server.csr" \
  -subj "/CN=localhost" 2>/dev/null

openssl x509 -req \
  -in "$OUT_DIR/untrusted-server.csr" \
  -CA "$OUT_DIR/untrusted-ca.crt" \
  -CAkey "$OUT_DIR/untrusted-ca.key" \
  -CAcreateserial \
  -out "$OUT_DIR/untrusted-server.crt" \
  -days 30 \
  -extfile "$OUT_DIR/server.ext" 2>/dev/null

# 5. Client mTLS cert signed by trusted CA
cat > "$OUT_DIR/client.ext" <<'EOF'
authorityKeyIdentifier=keyid,issuer
basicConstraints=CA:FALSE
keyUsage=digitalSignature,keyEncipherment
extendedKeyUsage=clientAuth
EOF

openssl req -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/client.key" \
  -out "$OUT_DIR/client.csr" \
  -subj "/CN=hyper-nats-client" 2>/dev/null

openssl x509 -req \
  -in "$OUT_DIR/client.csr" \
  -CA "$OUT_DIR/ca.crt" \
  -CAkey "$OUT_DIR/ca.key" \
  -CAcreateserial \
  -out "$OUT_DIR/client.crt" \
  -days 30 \
  -extfile "$OUT_DIR/client.ext" 2>/dev/null

# 6. Expired server cert signed by trusted CA via minimal openssl ca DB
CA_DB="$OUT_DIR/ca-db"
mkdir -p "$CA_DB/newcerts"
: > "$CA_DB/index.txt"
echo "1000" > "$CA_DB/serial"
cat > "$CA_DB/openssl.cnf" <<EOF
[ ca ]
default_ca = CA_default

[ CA_default ]
dir = $CA_DB
database = \$dir/index.txt
new_certs_dir = \$dir/newcerts
serial = \$dir/serial
certificate = $OUT_DIR/ca.crt
private_key = $OUT_DIR/ca.key
default_md = sha256
policy = policy_any
copy_extensions = copy

[ policy_any ]
commonName = supplied
EOF

openssl req -newkey rsa:2048 -nodes \
  -keyout "$OUT_DIR/expired.key" \
  -out "$OUT_DIR/expired.csr" \
  -subj "/CN=localhost" 2>/dev/null

openssl ca -batch -config "$CA_DB/openssl.cnf" \
  -in "$OUT_DIR/expired.csr" \
  -out "$OUT_DIR/expired.crt" \
  -startdate 20200101000000Z \
  -enddate 20200102000000Z \
  -extfile "$OUT_DIR/server.ext" 2>/dev/null || true

chmod 644 "$OUT_DIR"/*.crt "$OUT_DIR"/*.key 2>/dev/null || true
echo "[gen-certs] Certificates ready in $OUT_DIR"
