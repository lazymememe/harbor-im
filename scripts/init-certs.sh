#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../certs"
umask 077

files=(ca.crt ca.key server.crt server.key client.crt client.key)
existing=0
for file in "${files[@]}"; do
  if [[ -e "$file" ]]; then
    existing=$((existing + 1))
  fi
done

if [[ "$existing" -eq 0 ]]; then
  work=$(mktemp -d ./.cert-init-XXXXXX)
  trap 'rm -rf "$work"' EXIT
  openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$work/ca.key"
  openssl req -new -x509 -key "$work/ca.key" -sha256 -days 3650 \
    -subj '/CN=Harbor IM Development CA' -addext 'basicConstraints=critical,CA:TRUE' \
    -addext 'keyUsage=critical,keyCertSign,cRLSign' -out "$work/ca.crt"
  for role in server client; do
    openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$work/$role.key"
    openssl req -new -key "$work/$role.key" -subj "/CN=harbor-$role" -out "$work/$role.csr"
    openssl x509 -req -in "$work/$role.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" \
      -CAcreateserial -sha256 -days 365 -extfile "$role.ext" -out "$work/$role.crt"
  done
  chmod 644 "$work/ca.crt" "$work/server.crt" "$work/client.crt"
  for file in "${files[@]}"; do
    mv "$work/$file" "$file"
  done
elif [[ "$existing" -ne "${#files[@]}" ]]; then
  echo 'Incomplete certificate set in certs/; restore the missing files before continuing.' >&2
  exit 1
fi

# Compose runs as UID 65532. Grant access only to the leaf keys.
if [[ "$(uname -s)" == Linux ]]; then
  if ! command -v setfacl > /dev/null; then
    echo 'Install the acl package (setfacl) to allow the Compose service user to read the leaf keys.' >&2
    exit 1
  fi
  setfacl -m u:65532:r server.key client.key
fi
openssl verify -CAfile ca.crt -purpose sslserver server.crt
openssl verify -CAfile ca.crt -purpose sslclient client.crt
