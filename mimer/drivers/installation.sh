#!/bin/bash
# Installs the Mimer SQL client library (libmimerapi.so) for the Mimer connector.
# The library is proprietary and is not part of this repository. Before you deploy, copy it from a
# Mimer SQL 11 Linux x86-64 installation to drivers/libmimerapi.so, next to this script.
# It needs OpenSSL 3 (libcrypto.so.3).

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LIB_SOURCE="${SCRIPT_DIR}/libmimerapi.so"
LIB_DIR="/usr/local/lib"

if [ ! -f "${LIB_SOURCE}" ]; then
  echo "libmimerapi.so was not found next to installation.sh (${LIB_SOURCE})." >&2
  echo "Copy it from a Mimer SQL 11 Linux installation before deploying." >&2
  exit 1
fi

echo "Installing OpenSSL 3 runtime libraries..."
apt-get update
apt-get install -y libssl3

echo "Installing libmimerapi.so into ${LIB_DIR}..."
install -m 0755 "${LIB_SOURCE}" "${LIB_DIR}/libmimerapi.so"
ldconfig
ldd "${LIB_DIR}/libmimerapi.so"
echo "Mimer SQL client library installed at ${LIB_DIR}/libmimerapi.so."
