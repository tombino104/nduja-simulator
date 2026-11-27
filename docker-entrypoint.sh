#!/bin/sh
# A bind-mounted /data is often owned by root (or by the host user). Make it writable, then drop privileges.
set -e
if [ "$(id -u)" = "0" ]; then
  chown node:node "${DATA_DIR:-/data}" 2>/dev/null || true
  exec su-exec node "$@"
fi
exec "$@"
