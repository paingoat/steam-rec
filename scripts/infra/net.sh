#!/usr/bin/env bash
# net.sh — create the shared external Docker network used by every compose file (docs/infra-contract.md). Idempotent.
set -euo pipefail
NET="${STEAM_REC_NET:-steam-rec-net}"
if docker network inspect "$NET" >/dev/null 2>&1; then
  echo "network $NET exists"
else
  docker network create --driver bridge "$NET" >/dev/null && echo "network $NET created"
fi
