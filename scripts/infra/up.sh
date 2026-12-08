#!/usr/bin/env bash
# up.sh [--env-file infra/.env.local|infra/.env.vps] [--build] [profile...]
#   (no profile) silo   |   spark   |   airflow (= silo + spark + airflow)   |   web
# Creates the shared network, completes infra/.env (secrets, never printed), refuses to start when the sum of
# mem_limit of the services to start (+256 MiB) exceeds MemAvailable, then `docker compose up -d --wait`.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
ENV_FILE="$ROOT/infra/.env.local" BUILD=()
PROFILES=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --env-file) ENV_FILE="$(realpath "$2")"; shift 2 ;;
    --build) BUILD=(--build); shift ;;
    *) PROFILES+=("$1"); shift ;;
  esac
done
"$ROOT/scripts/infra/net.sh"
# migrate from the old standalone SILO compose (project steam-rec-silo): same container name and data dir
if [[ "$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' steam-rec-silo 2>/dev/null)" == "steam-rec-silo" ]]; then
  echo "replacing the old SILO container (infra/silo compose) with the one in infra/compose.yaml (data/silo is kept)"
  docker stop steam-rec-silo >/dev/null && docker rm steam-rec-silo >/dev/null
fi
python3 "$ROOT/scripts/infra/compose_tool.py" secrets
echo "memory check ($(basename "$ENV_FILE"): ${PROFILES[*]:-silo})"
python3 "$ROOT/scripts/infra/compose_tool.py" memcheck "$ENV_FILE" "${PROFILES[@]}"
[[ " ${PROFILES[*]} " == *" spark "* || " ${PROFILES[*]} " == *" airflow "* ]] && "$ROOT/scripts/infra/prefetch.sh" >/dev/null
P=(); for p in "${PROFILES[@]}"; do P+=(--profile "$p"); done
export GIT_SHA="$(git -C "$ROOT" rev-parse --short HEAD 2>/dev/null || echo unknown)"
docker compose -f "$ROOT/infra/compose.yaml" --env-file "$ROOT/infra/.env" --env-file "$ENV_FILE" "${P[@]}" \
  up -d --wait "${BUILD[@]}"
docker compose -f "$ROOT/infra/compose.yaml" --env-file "$ROOT/infra/.env" --env-file "$ENV_FILE" "${P[@]}" ps \
  --format 'table {{.Name}}\t{{.Status}}\t{{.Ports}}'
