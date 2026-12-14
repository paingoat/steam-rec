# Runs INSIDE the Colab kernel (foreground!) via:
#   colab exec -s steam-rec-mvp --timeout 5400 --env STAGES=silver,gold --env SCALE=full --env RUN_ID=<id> \
#       -f scripts/colab/run_stage.py
# Env: STAGES (comma list incl. 'ingest', 'game-meta', 'steamspy', 'eda-time', 'export', and v3:
#      'export-inputs', 'train-gpu', 'evaluate-v3', 'refit', 'report-v3', and the Kafka stream export:
#      'stream-topk' (GPU, MODELS), 'stream-als', 'stream-bundle'), SCALE, MODELS (v3 GPU stages),
#      RUN_ID (required except for ingest/game-meta/steamspy/eda-time), PHASE (name of the status file).
# Status: /content/work/status/<PHASE>.json = running|done|failed (+pid), read by scripts/colab/overnight.sh to
# tell "client died but the cell is still running" from "kernel died".
# Each stage: restore lake from Drive (if VM was reset) -> run (skips if done) -> mirror lake to Drive.
import json
import os
import sys
from pathlib import Path

ROOT = "/content/steam_rec"
sys.path.insert(0, ROOT + "/src")
os.environ.setdefault("STEAM_REC_GIT_SHA", Path(f"{ROOT}/.src_sha").read_text().strip())
os.chdir(ROOT)

from pathlib import Path

from steam_rec.common.config import load_config
from steam_rec.common.logging import LOG, setup_logging
from steam_rec.storage.sync import mirror

setup_logging()
SCALE = os.environ.get("SCALE", "full")
STAGES = [s for s in os.environ["STAGES"].split(",") if s]
RUN_ID = os.environ.get("RUN_ID", "")
cfg = load_config("colab", SCALE)
LAKE = Path(cfg.storage.local_root)
DRIVE = Path(cfg.storage.checkpoint_root)
if not Path("/content/drive/MyDrive").is_dir():
    raise SystemExit("Drive not mounted (/content/drive/MyDrive). Ask the user to run: colab-as <profile> drivemount -s <session>")
DRIVE.mkdir(parents=True, exist_ok=True)  # a fresh account has no Research/steam-rec folder yet

# size Spark to the VM (≈70% RAM for the driver in local[*] mode)
ram_gb = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1e9
os.environ.setdefault("STEAM_REC_DRIVER_MEMORY", f"{int(ram_gb * 0.7)}g")
os.environ.setdefault("STEAM_REC_SHUFFLE_PARTITIONS", str(max(16, (os.cpu_count() or 2) * 8)))
LOG.info("VM ram=%.1fGB cpus=%s driver=%s", ram_gb, os.cpu_count(), os.environ["STEAM_REC_DRIVER_MEMORY"])


def drive_run(rid):
    return DRIVE / rid


STATUS = Path("/content/work/status")
PHASE = os.environ.get("PHASE", "_".join(os.environ.get("STAGES", "x").split(",")))


def status(state, **kw):
    STATUS.mkdir(parents=True, exist_ok=True)
    import time

    (STATUS / f"{PHASE}.json").write_text(json.dumps({"phase": PHASE, "state": state, "pid": os.getpid(),
                                                       "ts": time.time(), **kw}))


def _sha(p):
    import hashlib

    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


def _table_dirs(rid):
    # Spark writes the URI-encoded key: "dataset=v28" lands on disk as "dataset%3Dv28" (same for run=)
    return [p for sub in ("silver", "gold") for p in (LAKE / sub).glob("*/dataset*/run*")
            if p.is_dir() and p.name.endswith(rid)]


def restore(rid):
    """After a VM reset /content is empty: Silver/Gold tables come back from per-table tars (SHA-256 checked),
    artifacts from the Drive mirror."""
    import tarfile

    tdir = drive_run(rid) / "lake_tar"
    for tar in sorted(tdir.glob("*.tar")) if tdir.exists() else []:
        rel = Path(tar.stem.replace("__", "/"))
        if (LAKE / rel).exists():
            continue
        want = (tar.parent / (tar.name + ".sha256")).read_text().split()[0]
        if _sha(tar) != want:
            raise SystemExit(f"checkpoint {tar.name} sha256 mismatch")
        with tarfile.open(tar) as t:
            t.extractall(LAKE / rel.parent, filter="data")
        LOG.info("restored %s from Drive tar", rel)
    src = drive_run(rid) / "lake" / "artifacts" / rid
    if src.exists() and not (LAKE / "artifacts" / rid).exists():
        LOG.info("restoring artifacts from Drive for %s", rid)
        mirror(src, LAKE / "artifacts" / rid)


def checkpoint(rid):
    """Silver/Gold: one tar per table on Drive (+ .sha256), written once (tables are immutable per run).
    Artifacts: mirror (many small JSONs + a few arrays)."""
    import shutil
    import tarfile

    tdir = drive_run(rid) / "lake_tar"
    tdir.mkdir(parents=True, exist_ok=True)
    for d in _table_dirs(rid):
        rel = d.relative_to(LAKE)
        name = str(rel).replace("/", "__") + ".tar"
        if (tdir / (name + ".sha256")).exists():
            continue
        tmp = Path("/content/work/tar") / name
        tmp.parent.mkdir(parents=True, exist_ok=True)
        with tarfile.open(tmp, "w") as t:
            t.add(d, arcname=d.name)
        sha = _sha(tmp)
        shutil.copy(tmp, tdir / name)
        if _sha(tdir / name) != sha:
            raise SystemExit(f"Drive copy of {name} is corrupt")
        (tdir / (name + ".sha256")).write_text(f"{sha}  {name}\n")
        tmp.unlink()
        LOG.info("checkpointed %s (%.1f MB)", rel, (tdir / name).stat().st_size / 1e6)
    if (LAKE / "artifacts" / rid).exists():
        mirror(LAKE / "artifacts" / rid, drive_run(rid) / "lake" / "artifacts" / rid, delete=True)


from steam_rec.cli import _ctx, _stage_fn
from steam_rec.pipelines.runner import run_stage

GPU_STAGES = {"train-gpu": "run_train_gpu", "evaluate-v3": "run_evaluate_v3", "stream-topk": "run_stream_topk"}
status("running", stages=STAGES)
failed = []
def main():
    for stage in STAGES:
        if stage == "ingest":
            # Same pinned Kaggle version, downloaded on the VM; verified against the local Bronze manifest.
            from steam_rec.ingestion.kaggle import ingest, verify_against_manifest
            from steam_rec.storage.store import get_store

            m = ingest(cfg, get_store(cfg))
            man = Path("/content/bronze_manifest_local.json")
            if not man.exists():  # v3: no local SILO manifest; Gold counts are checked against the v2 gold.json instead
                LOG.warning("no local Bronze manifest uploaded: skipping sha256 check (pinned Kaggle version %s)",
                            cfg.dataset.version)
                continue
            raw = LAKE / "bronze" / f"kaggle/v{cfg.dataset.version}/{m['ingest_run_id']}/raw"
            bad = verify_against_manifest(raw, json.loads(man.read_text()))
            if bad:
                raise SystemExit(f"Bronze on Colab differs from local Bronze: {bad}")
            LOG.info("✅ Colab Bronze matches local manifest (sha256) for %s", [f["name"] for f in m["files"]])
            continue
        if stage == "game-meta":
            # small enrichment Bronze built locally (steam-rec ingest-meta), uploaded as /content/game_meta.tgz
            import tarfile

            if Path("/content/game_meta.tgz").exists():
                with tarfile.open("/content/game_meta.tgz") as t:
                    t.extractall(LAKE / "bronze", filter="data")
            else:  # published earlier by the 'steamspy' stage
                mirror(DRIVE / "bronze_game_meta", LAKE / "bronze" / "game_meta")
            LOG.info("game_meta bronze: %s", sorted(p.name for p in (LAKE / "bronze" / "game_meta").iterdir()))
            continue
        if stage == "steamspy":
            # finish SteamSpy tags on the VM (fast network); resumes from the uploaded local cache
            import shutil

            from steam_rec.ingestion.game_meta import ingest_meta
            from steam_rec.storage.store import get_store

            cache = cfg.resolve_path(cfg.storage.staging_dir) / "steamspy_cache.jsonl"
            cache.parent.mkdir(parents=True, exist_ok=True)
            if Path("/content/steamspy_cache.jsonl").exists() and not cache.exists():
                shutil.copy("/content/steamspy_cache.jsonl", cache)
            res = ingest_meta(cfg, get_store(cfg), skip_hf=True)
            shutil.copy(cache, "/content/steamspy_cache.jsonl")
            mirror(LAKE / "bronze" / "game_meta", DRIVE / "bronze_game_meta")
            print(json.dumps({"stage": "steamspy", **res}))
            continue
        if stage == "eda-time":
            from steam_rec.pipelines.eda_time import run_eda_time
            from steam_rec.storage.store import get_store

            out = Path("/content/export/eda")
            rep = run_eda_time(cfg, get_store(cfg), out_dir=out)
            mirror(out, DRIVE / "eda")
            print(json.dumps({"stage": "eda-time", "candidates": len(rep["candidates"]), "out": str(out)}))
            continue
        if not RUN_ID:
            raise SystemExit("RUN_ID env is required for pipeline stages")
        restore(RUN_ID)
        if stage == "export":
            import shutil
            import tempfile

            from steam_rec.storage.bundle import make_bundle

            art = LAKE / "artifacts" / RUN_ID
            export_dir = Path("/content/export") / RUN_ID
            shutil.rmtree(export_dir, ignore_errors=True)
            with tempfile.TemporaryDirectory() as tmp:
                stage_dir = Path(tmp) / RUN_ID
                models_dir = art / "models"
                # serving bundle: full Spark ALS models (user factors, ~0.4 GB+) stay on Drive; serving needs item factors
                shutil.copytree(art, stage_dir,
                                ignore=lambda d, _n, md=models_dir: ["als", "als_trials"] if Path(d) == md else [])
                man = make_bundle(stage_dir, export_dir, RUN_ID, chunk_mb=45,
                                  meta={"run_id": RUN_ID, "git_sha": os.environ["STEAM_REC_GIT_SHA"]})
            mirror(export_dir, drive_run(RUN_ID) / "bundle", delete=True)
            print(json.dumps({"bundle_dir": str(export_dir), "parts": len(man["parts"]),
                              "tar_mb": round(man["tar_size"] / 1e6, 1)}))
            continue
        if stage.startswith("v4-"):
            # v4 evaluation (warm / full / cold, CIs, hybrids) on the lake of the v3 run (src/steam_rec/pipelines/eval_v4.py)
            import importlib
            import traceback
            from functools import partial

            from steam_rec.pipelines import eval_v4 as v4

            v4 = importlib.reload(v4)   # the kernel outlives execs: re-read STEAM_REC_V4_DRY, drop cached data
            ctx = _ctx("colab", SCALE, RUN_ID)
            name = stage.replace("v4", v4.NS, 1)
            force = stage in os.environ.get("FORCE_STAGES", "").split(",")   # re-run despite the stage marker
            if stage in ("v4-fit", "v4-weights", "v4-legacy"):
                if stage == "v4-fit":
                    fn, models = v4.run_v4_fit, os.environ.get("MODELS") or ",".join(v4.V4_MODELS)
                elif stage == "v4-legacy":   # v2 Spark models on the v4.1 protocol B (eval_v4_legacy.py)
                    from steam_rec.pipelines import eval_v4_legacy as v4l

                    v4l = importlib.reload(v4l)
                    fn, models = v4l.run_v4_legacy, os.environ.get("MODELS") or ",".join(v4.LEGACY_MODELS)
                else:   # weights kept for serving: SASRec refit B (WEIGHT_MODELS, default sasrec)
                    fn, models = v4.run_v4_weights, os.environ.get("WEIGHT_MODELS") or "sasrec"
                for m in [x for x in models.split(",") if x]:
                    try:
                        res = run_stage(ctx, f"{name}.{m}", partial(fn, model=m), force=force)
                        print(json.dumps({"stage": stage, "model": m, "status": "done",
                                          "metrics": res.get("metrics")}, default=str))
                    except Exception as e:  # noqa: BLE001 - next model; recorded and reported
                        failed.append(f"{stage}.{m}")
                        ctx.put_json(ctx.art(v4.NS, "failed", f"{stage}.{m}.json"),
                                     {"error": f"{type(e).__name__}: {e}", "traceback": traceback.format_exc()[-6000:]})
                        print(json.dumps({"stage": stage, "model": m, "status": "failed", "error": str(e)[:500]}))
                    checkpoint(RUN_ID)
                continue
            from steam_rec.pipelines import serving_v41

            serving_v41 = importlib.reload(serving_v41)
            fn = {"v4-targets": v4.run_v4_targets, "v4-rescore": v4.run_v4_rescore, "v4-report": v4.run_v4_report,
                  "v4-stream": v4.run_v4_stream, "v4-serving": serving_v41.run_v4_serving}[stage]
            res = run_stage(ctx, name, fn, force=force)
            checkpoint(RUN_ID)
            print(json.dumps({"stage": stage, "run_id": RUN_ID, "status": "done", "metrics": res.get("metrics")},
                             default=str))
            continue
        if stage in GPU_STAGES or stage == "report-v3":
            import traceback
            from functools import partial

            from steam_rec.pipelines import modeling_v3 as v3

            ctx = _ctx("colab", SCALE, RUN_ID)
            if stage == "report-v3":
                md = v3.report_v3(ctx)
                ctx.store.put_text(ctx.art("v3", "report", "benchmark_v3.md"), md)
                checkpoint(RUN_ID)
                print(md)
                continue
            incomplete = False
            for m in [x for x in os.environ.get("MODELS", ",".join(v3.GPU_MODELS)).split(",") if x]:
                try:
                    res = run_stage(ctx, f"{stage}.{m}", partial(getattr(v3, GPU_STAGES[stage]), model=m))
                    incomplete |= "incomplete" in res
                    print(json.dumps({"stage": stage, "model": m, "status": "incomplete" if "incomplete" in res
                                      else "done", "metrics": res.get("metrics")}, default=str))
                except Exception as e:  # noqa: BLE001 - next model; the failure is recorded and reported
                    failed.append(f"{stage}.{m}")
                    ctx.put_json(ctx.art("v3", "failed", f"{stage}.{m}.json"),
                                 {"error": f"{type(e).__name__}: {e}", "traceback": traceback.format_exc()[-6000:]})
                    print(json.dumps({"stage": stage, "model": m, "status": "failed", "error": str(e)[:500]}))
                checkpoint(RUN_ID)
            if incomplete:
                return
            continue
        ctx = _ctx("colab", SCALE, RUN_ID)
        res = run_stage(ctx, stage, _stage_fn(stage))
        checkpoint(RUN_ID)
        status = "incomplete" if "incomplete" in res else "done"
        print(json.dumps({"stage": stage, "run_id": RUN_ID, "status": status, "detail": res.get("incomplete")}))
        if status != "done":
            return  # later stages depend on this one


try:
    main()
except BaseException as e:
    status("failed", failed=failed + [f"{type(e).__name__}: {e}"[:500]])
    raise
status("failed" if failed else "done", failed=failed)
