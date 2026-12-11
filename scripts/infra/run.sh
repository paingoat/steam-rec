#!/usr/bin/env bash
# run.sh [--env-file infra/.env.vps] <command...> — one-off Spark driver on the cluster (profile spark must be up):
#   scripts/infra/run.sh steam-rec fixture --out /tmp/fx
#   scripts/infra/run.sh sh -c 'steam-rec fixture --out /tmp/fx && steam-rec ingest --env cluster --raw-dir /tmp/fx'
#   scripts/infra/run.sh steam-rec run all --env cluster --scale fixture --run-id fx-demo
# Driver UI while it runs: http://127.0.0.1:4041 ; cluster UI: http://127.0.0.1:8080
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
ENV_FILE="$ROOT/infra/.env.local"
[[ "${1:-}" == "--env-file" ]] && { ENV_FILE="$(realpath "$2")"; shift 2; }
python3 "$ROOT/scripts/infra/compose_tool.py" memcheck "$ENV_FILE" --service spark-client client
docker compose -f "$ROOT/infra/compose.yaml" --env-file "$ROOT/infra/.env" --env-file "$ENV_FILE" --profile client \
  run --rm --service-ports --no-deps spark-client "$@"
