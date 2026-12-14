#!/usr/bin/env bash
# overnight.sh — v3 / v4 runs on Colab, resumable state machine. VER=v4 runs the v4 evaluation on the v3 lake. Re-run it after any stop: finished phases are skipped
# (.local/v3/done/<phase>), finished trials/stages are skipped on the VM (stage markers + Drive checkpoints).
#   scripts/colab/overnight.sh            run everything that is left
#   PHASES="train gpu.ease" scripts/colab/overnight.sh   run only these phases
# Exit codes: 0 all done (VM stopped) | 3 NEED_DRIVE_AUTH (open the URL in .local/HANDOFF.md, then
#   scripts/colab/drivemount.sh enter, re-run) | 4 NEED_AGENT (phase failed: see log) | 5 no VM | 6 CU cap reached
# Colab rules (CLAUDE.md): foreground exec only, explicit --timeout, `< /dev/null`, one session name, stop at the end.
set -uo pipefail
REPO="$(git rev-parse --show-toplevel)"; cd "$REPO"; . ./.colab.conf
export VER=${VER:-v3}; ST=.local/$VER; mkdir -p "$ST/done" .local/logs
if [[ $VER != v3 ]]; then  # v4: same run (Silver/Gold/models restored from Drive), own state, session and CU cap
  [[ -f $ST/run_id ]] || cp .local/v3/run_id "$ST/run_id"; cp -n .local/v3/smoke_run_id "$ST/" 2>/dev/null
  COLAB_SESS=steam-rec-$VER; CU_CAP=${V4_CU_CAP:-40}
fi
OVL=.local/logs/overnight.log; HO=.local/HANDOFF.md
[[ -f $ST/run_id ]] || echo "$(date -u +%Y%m%dT%H%M%SZ)-$(git rev-parse --short HEAD)-v3full" > "$ST/run_id"
[[ -f $ST/smoke_run_id ]] || echo "$(date -u +%Y%m%dT%H%M%SZ)-$(git rev-parse --short HEAD)-v3smoke" > "$ST/smoke_run_id"
RID=$(cat "$ST/run_id"); SRID=$(cat "$ST/smoke_run_id")

export GUARD_MIN_AVAIL_MB=${GUARD_MIN_AVAIL_MB:-1200}   # colab clients are light; still refuse on a starving box
log() { echo "[$(date '+%F %T')] $*" | tee -a "$OVL" >&2; }
handoff() { echo "- $(date '+%F %T') — $*" >> "$HO"; log "HANDOFF: $*"; }
c() { scripts/local/guard.sh colab -- colab-as "$COLAB_PROFILE" "$@" 2> >(grep -v -E 'new version|colab update|silence this' >&2); }

vm_alive() { c sessions 2>/dev/null | grep -q -- "$COLAB_SESS"; }
balance() { c usage 2>/dev/null | sed -nE 's/.*balance: ([0-9.]+).*/\1/p' | head -1; }
check_cu() {
  local b; b=$(balance); [[ -z $b ]] && return 0
  [[ -f $ST/cu_start ]] || echo "$b" > "$ST/cu_start"
  local spent; spent=$(awk -v a="$(cat "$ST/cu_start")" -v b="$b" 'BEGIN{printf "%.1f", a-b}')
  echo "$spent" > "$ST/cu_spent"
  if awk -v s="$spent" -v cap="$CU_CAP" 'BEGIN{exit !(s>cap)}'; then
    handoff "CU cap reached (spent $spent > $CU_CAP): stopping VM"; c stop -s "$COLAB_SESS" < /dev/null; exit 6
  fi
}

ensure_vm() {
  vm_alive && return 0
  rm -f "$ST/vm_sha" "$ST/vm_drive"
  log "creating session $COLAB_SESS ($COLAB_GPU)"
  local rounds=${VM_ROUNDS:-20} acc=(--gpu "$COLAB_GPU")
  [[ $COLAB_GPU == cpu ]] && acc=()   # COLAB_GPU=cpu: CPU runtime (numpy-only stages such as v4.stream)
  for i in $(seq 1 "$rounds"); do  # owner decision 2026-12-07: A100 only, no L4 fallback
    for hm in $([[ ${COLAB_HIGHMEM:-0} == 1 ]] && echo --high-mem) ""; do
      c new -s "$COLAB_SESS" "${acc[@]}" $hm < /dev/null >> "$OVL" 2>&1 && vm_alive &&
        { handoff "VM created ($COLAB_GPU ${hm:-standard}) at round $i"; return 0; }
      log "new $COLAB_GPU ${hm:-standard} failed (round $i/$rounds)"
    done
    (( i < rounds )) && sleep "${VM_SLEEP:-300}"   # VM_SLEEP: pause between rounds (each 503 already takes ~3 min)
  done
  handoff "no $COLAB_GPU after ${VM_ROUNDS:-20} rounds: not running tonight"; exit 5
}

bootstrap() {  # idempotent per commit: re-uploads code when HEAD changed (agent fixes during the night)
  local sha; sha=$(git log -1 --format=%H -- src scripts configs tests requirements-colab.txt requirements-colab-gpu.txt pyproject.toml)  # docs-only commits do not restart the kernel
  [[ -f $ST/vm_sha && $(cat "$ST/vm_sha") == "$sha" ]] && return 0
  if [[ -f $ST/vm_sha ]]; then  # new code on a live VM: imported modules are cached in the kernel -> restart it
    c restart-kernel -s "$COLAB_SESS" < /dev/null >> "$OVL" 2>&1; sleep 10
  fi
  git archive --format=tar.gz -o .local/src.tgz HEAD && echo "$sha" > .local/src.sha
  c upload -s "$COLAB_SESS" .local/src.tgz /content/src.tgz < /dev/null >> "$OVL" 2>&1 &&
  c upload -s "$COLAB_SESS" .local/src.sha /content/src.sha < /dev/null >> "$OVL" 2>&1 &&
  c exec -s "$COLAB_SESS" --timeout 900 -f scripts/colab/bootstrap.py < /dev/null >> "$OVL" 2>&1 &&
  c exec -s "$COLAB_SESS" --timeout 900 -f scripts/colab/gpu_setup.py < /dev/null >> "$OVL" 2>&1 ||
    { log "bootstrap failed"; return 1; }
  echo "$sha" > "$ST/vm_sha"; log "code ${sha:0:7} installed on VM"
}

ensure_drive() {
  [[ -f $ST/vm_drive ]] && return 0
  local out; out=$(c exec -s "$COLAB_SESS" --timeout 120 --env PHASE=none -f scripts/colab/status.py < /dev/null 2>&1)
  if grep -q "DRIVE True" <<< "$out"; then touch "$ST/vm_drive"; return 0; fi
  local url; url=$(scripts/colab/drivemount.sh start | grep -m1 -oE 'https://accounts.google.com[^ ]+')
  sleep 5
  if c exec -s "$COLAB_SESS" --timeout 120 --env PHASE=none -f scripts/colab/status.py < /dev/null 2>&1 | grep -q "DRIVE True"; then
    touch "$ST/vm_drive"; return 0
  fi
  handoff "NEED_DRIVE_AUTH: open the OAuth URL (log: .local/logs/drivemount.log) as the profile's Google account, Allow, then scripts/colab/drivemount.sh enter && re-run overnight.sh. URL: ${url:-see log}"
  exit 3
}

cur_round() { awk '/^=== /{buf=""} {buf=buf $0 "\n"} END{printf "%s", buf}' "$1"; }  # output of the latest round only

prepare() { ensure_vm; bootstrap || return 1; ensure_drive; check_cu; }

remote_status() {  # non-blocking (contents API): works while the kernel is busy
  rm -f "$ST/st.json"
  c download -s "$COLAB_SESS" "/content/work/status/$1.json" "$ST/st.json" < /dev/null > /dev/null 2>&1
  [[ -f $ST/st.json ]] && python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["state"])' "$ST/st.json" || echo missing
}

# run_phase <name> <timeout_s> <max_rounds> KEY=VAL...   (rounds: re-exec while the stage reports "incomplete")
run_phase() {
  local name=$1 to=$2 rounds=$3; shift 3
  [[ -f $ST/done/$name ]] && { log "skip $name (done)"; return 0; }
  local envs=(--env "PHASE=$name"); for kv in "$@"; do envs+=(--env "$kv"); done
  local lg=".local/logs/${VER}_${name}.log" fails=0 round=0
  while (( round < rounds )); do
    prepare || { fails=$((fails+1)); (( fails > 4 )) && { handoff "NEED_AGENT: cannot prepare VM for $name"; exit 4; }; sleep 60; continue; }
    round=$((round+1)); log "▶ $name round $round/$rounds (timeout ${to}s)"
    echo "=== $(date '+%F %T') round $round" >> "$lg"
    c exec -s "$COLAB_SESS" --timeout "$to" "${envs[@]}" -f scripts/colab/run_stage.py < /dev/null >> "$lg" 2>&1
    local rc=$? st; st=$(remote_status "$name")
    if [[ $st == running ]] && vm_alive; then   # client died / timed out locally while the cell keeps running
      log "$name: client ended (rc=$rc) but cell still running → waiter exec"
      c exec -s "$COLAB_SESS" --timeout "$to" --env "PHASE=$name" -f scripts/colab/status.py < /dev/null >> "$lg" 2>&1
      st=$(remote_status "$name")
    fi
    case $st in
      done)
        if cur_round "$lg" | grep -q '"status": "incomplete"'; then log "$name incomplete → next round"; continue; fi
        touch "$ST/done/$name"; handoff "✅ $name done (CU spent $(cat "$ST/cu_spent" 2>/dev/null || echo ?))"; return 0 ;;
      failed)
        if cur_round "$lg" | grep -q '"status": "incomplete"'; then continue; fi
        if cur_round "$lg" | grep -q '"status": "failed", "error"' && ! cur_round "$lg" | grep -q Traceback; then
          touch "$ST/done/$name"; handoff "⚠️ $name finished with model failures (see v3/failed/ on the VM, log $lg)"; return 0
        fi
        handoff "NEED_AGENT: $name failed — $(grep -E 'Error|error' "$lg" | tail -1 | cut -c1-300)"; exit 4 ;;
      *)
        fails=$((fails+1)); round=$((round-1))
        log "$name: state=$st rc=$rc vm_alive=$(vm_alive && echo y || echo n) (fail $fails)"
        (( fails > 4 )) && { handoff "NEED_AGENT: $name keeps failing before start (state=$st)"; exit 4; }
        sleep $(( 30 * fails * fails )) ;;
    esac
  done
  handoff "NEED_AGENT: $name still incomplete after $rounds rounds"; exit 4
}

finish() {
  local A="/content/work/lake/artifacts/$RID"
  mkdir -p "reports/v3"
  c download -s "$COLAB_SESS" "$A/v3/report/benchmark_v3.md" reports/benchmark_v3.md < /dev/null >> "$OVL" 2>&1
  for f in test.json test_refit.json validation.json; do
    c download -s "$COLAB_SESS" "$A/metrics/$f" "reports/v3/$f" < /dev/null >> "$OVL" 2>&1
  done
  c stop -s "$COLAB_SESS" < /dev/null >> "$OVL" 2>&1
  sleep 5; vm_alive && handoff "⚠️ session still listed after stop" || handoff "🏁 all phases done, VM stopped. Report: reports/benchmark_v3.md"
}

finish_stream() {  # files for HF (scripts/demo/verify_stream.py, publish_stream.py), then stop the VM
  local A="/content/work/lake/artifacts/$RID/stream" D="data/inbox/stream/$RID"
  mkdir -p "$D"
  for f in topk_stream.parquet catalog.parquet stream_manifest.json; do
    c download -s "$COLAB_SESS" "$A/$f" "$D/$f" < /dev/null >> "$OVL" 2>&1 || handoff "⚠️ download $f failed"
  done
  c stop -s "$COLAB_SESS" < /dev/null >> "$OVL" 2>&1
  sleep 5; vm_alive && handoff "⚠️ session still listed after stop" || handoff "🏁 stream export done, VM stopped: $D"
}

finish_stream_v4() {  # v4.1 top-K for the Kafka branch (verify_stream.py, publish_stream.py), then stop the VM
  local A="/content/work/lake/artifacts/$RID/stream_v4" D="data/inbox/stream/$RID-v41"
  mkdir -p "$D"
  for f in topk_stream.parquet catalog.parquet stream_manifest.json; do
    c download -s "$COLAB_SESS" "$A/$f" "$D/$f" < /dev/null >> "$OVL" 2>&1 || handoff "⚠️ download $f failed"
  done
  c stop -s "$COLAB_SESS" < /dev/null >> "$OVL" 2>&1
  sleep 5; vm_alive && handoff "⚠️ session still listed after stop" || handoff "🏁 v4.1 stream export done, VM stopped: $D"
}

download_v4_report() {  # report + metrics + validation hybrids (+ legacy fit info when present)
  local A="/content/work/lake/artifacts/$RID/v4"
  mkdir -p reports/v4
  c download -s "$COLAB_SESS" "$A/report/benchmark_v4.md" reports/benchmark_v4.md < /dev/null >> "$OVL" 2>&1
  python3 scripts/colab/md_from_download.py reports/benchmark_v4.md >> "$OVL" 2>&1   # Jupyter may send .md as a notebook
  for f in report/metrics.json hybrid_val.json rescore.json inputs/meta.json weights/sasrec_B.json; do
    c download -s "$COLAB_SESS" "$A/$f" "reports/v4/$(basename "$f")" < /dev/null >> "$OVL" 2>&1 || handoff "⚠️ download $f failed"
  done
  for m in popularity_all cb_tfidf als_spark; do   # v4-legacy (protocol B, v3 gate)
    c download -s "$COLAB_SESS" "$A/fit/${m}_B.json" "reports/v4/legacy_${m}_B.json" < /dev/null >> "$OVL" 2>&1 || true
  done
}

finish_serving() {  # serving bundle v4.1 (scripts/demo/verify_serving.py, publish_serving.py), then stop the VM
  local A="/content/work/lake/artifacts/$RID/serving_v41" D="data/inbox/serving/$RID-v41"
  mkdir -p "$D/topk"
  c download -s "$COLAB_SESS" "$A/manifest.json" "$D/manifest.json" < /dev/null >> "$OVL" 2>&1 ||
    { handoff "⚠️ download serving manifest failed"; return 1; }
  for f in $(python3 -c 'import json,sys;print(" ".join(json.load(open(sys.argv[1]))["files"]))' "$D/manifest.json"); do
    c download -s "$COLAB_SESS" "$A/$f" "$D/$f" < /dev/null >> "$OVL" 2>&1 || handoff "⚠️ download $f failed"
  done
  c stop -s "$COLAB_SESS" < /dev/null >> "$OVL" 2>&1
  sleep 5; vm_alive && handoff "⚠️ session still listed after stop" || handoff "🏁 serving v4.1 export done, VM stopped: $D"
}

finish_v4() {  # report + metrics + validation hybrids, then stop the VM
  download_v4_report
  c stop -s "$COLAB_SESS" < /dev/null >> "$OVL" 2>&1
  sleep 5; vm_alive && handoff "⚠️ session still listed after stop" || handoff "🏁 v4 done, VM stopped. Report: reports/benchmark_v4.md"
}

# trap: a run that ends on an error must not leave the VM burning CU. Kept: exit 0 (finish stops it), 3
# (NEED_DRIVE_AUTH: the mount continues on this VM), and 4 when KEEP_VM_ON_FAIL=1 (an agent is watching and fixes
# the code on the live VM; it must stop the VM itself).
on_exit() {
  local rc=$?
  (( rc == 0 || rc == 3 )) && return
  if [[ ${KEEP_VM_ON_FAIL:-0} == 1 && $rc == 4 ]]; then handoff "exit 4, KEEP_VM_ON_FAIL=1: VM $COLAB_SESS kept"; return; fi
  if vm_alive; then handoff "exit $rc: stopping VM $COLAB_SESS"; c stop -s "$COLAB_SESS" < /dev/null >> "$OVL" 2>&1; fi
}
trap on_exit EXIT

V4ALL="v4.dry v4.targets v4.rescore v4.fit.sasrec v4.fit.ease v4.fit.cb_ext v4.fit.two_tower_cold v4.fit.pop_recent_ext
v4.fit.pop_recent v4.fit.ials v4.report"
# v4.1 (V4SET=b): models and hybrids added after v4.0; report re-run over all candidates
V4B="v4.dry2 v4.fit.two_tower v4.fit.cb_emb_ext v4.fit.two_tower_cold_fx v4.weights.sasrec v4.report2"
ALL="data smoke gold train export gpu.pop_recent gpu.ease gpu.ials gpu.cb_emb gpu.sasrec gpu.two_tower refit
eval.pop_recent eval.ease eval.ials eval.cb_emb eval.sasrec eval.two_tower evaluate report"
declare -A FITS=([pop_recent]=10 [ease]=10 [ials]=4 [cb_emb]=10 [sasrec]=1 [two_tower]=1)
handoff "overnight.sh start: run $RID (smoke $SRID), pid $$"
[[ $VER == v4 ]] && ALL=$V4ALL
[[ $VER == v4 && ${V4SET:-a} == b ]] && ALL=$V4B
for ph in ${PHASES:-$ALL}; do
  case $ph in
    v4.dry) run_phase "$ph" 3600 1 STAGES=v4-targets,v4-rescore,v4-fit,v4-report STEAM_REC_V4_DRY=1 \
              MODELS=sasrec,cb_ext,two_tower_cold,pop_recent_ext,pop_recent SCALE=full RUN_ID="$RID" ;;
    v4.dry2) run_phase "$ph" 3600 1 STAGES=v4-fit,v4-weights,v4-report STEAM_REC_V4_DRY=1 FORCE_STAGES=v4-report \
              MODELS=two_tower,cb_emb_ext,two_tower_cold_fx WEIGHT_MODELS=sasrec SCALE=full RUN_ID="$RID" ;;
    v4.weights.*) m=${ph#v4.weights.}; run_phase "$ph" 3600 1 STAGES=v4-weights WEIGHT_MODELS="$m" \
              STEAM_REC_V4_DRY=0 SCALE=full RUN_ID="$RID" ;;
    v4.report2) run_phase "$ph" 3600 1 STAGES=v4-report FORCE_STAGES=v4-report STEAM_REC_V4_DRY=0 SCALE=full \
              RUN_ID="$RID" && finish_v4 ;;
    # Kafka export of the v4.1 systems (not in V4ALL / V4B; CPU is enough): PHASES=v4.stream COLAB_GPU=cpu
    v4.stream) run_phase "$ph" 2400 1 STAGES=v4-stream STEAM_REC_V4_DRY=0 SCALE=full RUN_ID="$RID" &&
              finish_stream_v4 ;;
    # serving bundle v4.1 (not in V4ALL / V4B; CPU high-mem): PHASES="v4.dry3 v4.legacy v4.report3 v4.serving"
    v4.dry3) run_phase "$ph" 3600 1 STAGES=v4-legacy,v4-report,v4-serving STEAM_REC_V4_DRY=1 \
              FORCE_STAGES=v4-report,v4-serving MODELS=popularity_all,cb_tfidf SCALE=full RUN_ID="$RID" ;;
    # MODELS / FORCE_STAGES explicit: the kernel keeps os.environ across execs (a dry phase's MODELS would leak)
    v4.legacy) run_phase "$ph" 5400 1 STAGES=v4-legacy MODELS=popularity_all,cb_tfidf,als_spark FORCE_STAGES= \
              STEAM_REC_V4_DRY=0 SCALE=full RUN_ID="$RID" ;;
    v4.report3) run_phase "$ph" 3600 1 STAGES=v4-report FORCE_STAGES=v4-report STEAM_REC_V4_DRY=0 SCALE=full \
              RUN_ID="$RID" && download_v4_report ;;
    v4.serving) run_phase "$ph" 2400 1 STAGES=v4-serving FORCE_STAGES=v4-serving STEAM_REC_V4_DRY=0 SCALE=full RUN_ID="$RID" &&
              finish_serving ;;
    v4.targets|v4.rescore) run_phase "$ph" 3600 1 STAGES="v4-${ph#v4.}" STEAM_REC_V4_DRY=0 SCALE=full RUN_ID="$RID" ;;
    v4.fit.*) m=${ph#v4.fit.}; run_phase "$ph" 5400 1 STAGES=v4-fit MODELS="$m" STEAM_REC_V4_DRY=0 SCALE=full RUN_ID="$RID" ;;
    v4.report) run_phase "$ph" 3600 1 STAGES=v4-report STEAM_REC_V4_DRY=0 SCALE=full RUN_ID="$RID" && finish_v4 ;;
    data)   run_phase data 2400 1 STAGES=ingest,game-meta SCALE=full ;;
    smoke)  run_phase smoke 3000 3 STAGES=silver,gold,train,export-inputs,train-gpu,evaluate-v3,refit,report-v3 \
              SCALE=smoke RUN_ID="$SRID" ;;
    gold)   run_phase gold 3000 1 STAGES=silver,gold SCALE=full RUN_ID="$RID" ;;
    train)  run_phase train 4200 3 STAGES=train SCALE=full RUN_ID="$RID" STEAM_REC_MAX_ALS_FITS=1 ;;
    export) run_phase export 2400 1 STAGES=export-inputs SCALE=full RUN_ID="$RID" ;;
    gpu.*)  m=${ph#gpu.}; run_phase "$ph" 5400 8 STAGES=train-gpu MODELS="$m" SCALE=full RUN_ID="$RID" \
              STEAM_REC_MAX_FITS="${FITS[$m]}" ;;
    eval.*) m=${ph#eval.}; run_phase "$ph" 5400 1 STAGES=evaluate-v3 MODELS="$m" SCALE=full RUN_ID="$RID" ;;
    refit)  run_phase refit 4200 1 STAGES=refit SCALE=full RUN_ID="$RID" ;;
    evaluate) run_phase evaluate 2400 1 STAGES=evaluate SCALE=full RUN_ID="$RID" ;;
    report) run_phase report 2400 1 STAGES=report-v3,export SCALE=full RUN_ID="$RID" && finish ;;
    # Kafka stream export (not in ALL): PHASES="stream.sasrec stream.ease stream.pop_recent stream.als stream.bundle"
    stream.als)    run_phase "$ph" 4200 1 STAGES=stream-als SCALE=full RUN_ID="$RID" ;;
    stream.bundle) run_phase "$ph" 2400 1 STAGES=stream-bundle SCALE=full RUN_ID="$RID" && finish_stream ;;
    stream.*) m=${ph#stream.}; run_phase "$ph" 2400 1 STAGES=stream-topk MODELS="$m" SCALE=full RUN_ID="$RID" ;;
    *) log "unknown phase $ph"; exit 2 ;;
  esac
done
exit 0
