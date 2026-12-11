#!/usr/bin/env bash
# down.sh [profile...] — stop and remove the containers of the given profiles (default: all of this project).
# Volumes (Airflow DB/logs) and the lake (data/silo) are kept. The shared network is never removed here.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
if [[ $# -eq 0 ]]; then P=(--profile '*'); else P=(); for p in "$@"; do P+=(--profile "$p"); done; fi
docker compose -f "$ROOT/infra/compose.yaml" --env-file "$ROOT/infra/.env" --env-file "$ROOT/infra/.env.local" \
  "${P[@]}" down
