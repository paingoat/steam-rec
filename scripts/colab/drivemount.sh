#!/usr/bin/env bash
# drivemount.sh — mount Drive on the session without a terminal: `colab drivemount` runs in the background with its
# stdin on a FIFO; the OAuth URL is printed, confirmed in the browser (signed in as the profile's Google account),
# then `enter` sends the Enter key and waits for "Mounted at".
#   scripts/colab/drivemount.sh start | enter | status
set -uo pipefail
REPO="$(git rev-parse --show-toplevel)"; . "$REPO/.colab.conf"
[[ ${VER:-v3} != v3 ]] && COLAB_SESS=steam-rec-$VER   # same session name as overnight.sh (VER=v4)
D="$REPO/.local"; FIFO="$D/drivemount.fifo"; mkdir -p "$D/logs"; LOG="$D/logs/drivemount.log"
case "${1:-}" in
  start)
    rm -f "$FIFO"; mkfifo "$FIFO"
    nohup bash -c "exec 3<>'$FIFO'; colab-as '$COLAB_PROFILE' drivemount -s '$COLAB_SESS' <&3" > "$LOG" 2>&1 &
    echo $! > "$D/drivemount.pid"
    for _ in $(seq 1 60); do grep -qaoE 'https://accounts.google.com[^ ]+' "$LOG" && break
      grep -qaiE 'mounted at|already' "$LOG" && break; sleep 2; done
    grep -aoE 'https://accounts.google.com[^ ]+' "$LOG" | head -1; tail -3 "$LOG" ;;
  enter)
    echo > "$FIFO"
    for _ in $(seq 1 90); do grep -qaiE 'mounted at|error|fail' "$LOG" && break; sleep 2; done
    tail -3 "$LOG"; grep -qai 'mounted at' "$LOG" ;;
  status) tail -5 "$LOG" ;;
  *) sed -n '2,5p' "$0"; exit 2 ;;
esac
