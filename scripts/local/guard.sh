#!/usr/bin/env bash
# guard.sh — run a LOCAL command inside a resource-capped cgroup so it can never freeze the 16 GB laptop.
#   scripts/local/guard.sh <profile> -- <command...>
# Profiles (memory cap / CPU quota):
#   test    3G  / 400%   pytest, ruff, small scripts
#   docker  1G  / 200%   short-lived local containers (SILO); the container itself also gets --memory
#   colab   512M / 50%   colab CLI clients (they busy-wait 100% CPU while the remote kernel is busy)
#   light   1G  / 100%   anything else
# Over the cap the kernel OOM-kills only this scope. Refuses to start when MemAvailable < GUARD_MIN_AVAIL_MB
# (default 2500). Profiles test/docker take an exclusive lock (.local/heavy.lock): one heavy local task at a time.
set -euo pipefail

prof="${1:-}"; shift || true
[[ "${1:-}" == "--" ]] && shift
[[ -n "$prof" && $# -gt 0 ]] || { sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit 2; }

case "$prof" in
  test)   MEM=3G;   CPU=400%; LOCK=1 ;;
  docker) MEM=1G;   CPU=200%; LOCK=1 ;;
  colab)  MEM=512M; CPU=50%;  LOCK=0 ;;
  light)  MEM=1G;   CPU=100%; LOCK=0 ;;
  *) echo "guard: unknown profile '$prof'" >&2; exit 2 ;;
esac

REPO="$(git rev-parse --show-toplevel 2>/dev/null || pwd)"
mkdir -p "$REPO/.local/logs"
avail_mb=$(awk '/MemAvailable/ {print int($2/1024)}' /proc/meminfo)
min_mb="${GUARD_MIN_AVAIL_MB:-2500}"
if (( avail_mb < min_mb )); then
  echo "[guard $(date +%T)] REFUSED '$*': MemAvailable=${avail_mb}MB < ${min_mb}MB" | tee -a "$REPO/.local/logs/guard.log" >&2
  exit 75
fi

run=(systemd-run --user --scope --quiet --collect -p "MemoryMax=$MEM" -p MemorySwapMax=0 -p "CPUQuota=$CPU"
     nice -n 10 ionice -c3 "$@")
if (( LOCK )); then
  exec flock -w 600 "$REPO/.local/heavy.lock" "${run[@]}"
fi
exec "${run[@]}"
