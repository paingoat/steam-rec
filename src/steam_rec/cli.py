"""steam-rec CLI: same entrypoints on local and Colab (only --env changes)."""

from __future__ import annotations

import json
from pathlib import Path

import typer

from steam_rec.common.config import load_config
from steam_rec.common.logging import LOG, setup_logging

app = typer.Typer(no_args_is_help=True, add_completion=False)
storage_app = typer.Typer(no_args_is_help=True)
app.add_typer(storage_app, name="storage")

EnvOpt = typer.Option("local", "--env", help="local | colab | cluster | demo")
ScaleOpt = typer.Option("smoke", "--scale", help="fixture | smoke | dev | full")


@app.callback()
def _main(log_level: str = typer.Option("INFO", "--log-level")) -> None:
    setup_logging(log_level)


@storage_app.command("init")
def storage_init(env: str = EnvOpt) -> None:
    """Create the lake bucket (S3) or root directory (local)."""
    from steam_rec.storage.store import S3Store, get_store

    cfg = load_config(env)
    store = get_store(cfg)
    if isinstance(store, S3Store):
        created = store.ensure_bucket()
        LOG.info("bucket %s %s at %s", cfg.storage.bucket, "created" if created else "exists", store.endpoint)
    else:
        store.root.mkdir(parents=True, exist_ok=True)
        LOG.info("local lake root %s", store.root)


@app.command("ingest")
def ingest_cmd(env: str = EnvOpt, raw_dir: str = typer.Option(None, help="use already-downloaded files")) -> None:
    """Download pinned Kaggle version and publish an immutable Bronze snapshot (+manifest)."""
    from pathlib import Path

    from steam_rec.ingestion.kaggle import ingest
    from steam_rec.storage.store import get_store

    cfg = load_config(env)
    m = ingest(cfg, get_store(cfg), Path(raw_dir) if raw_dir else None)
    typer.echo(json.dumps({"ingest_run_id": m["ingest_run_id"], "files": [(f["name"], f["size"]) for f in m["files"]]}))


@app.command("fixture")
def fixture_cmd(out: str = typer.Option("data/fixture/raw", "--out"), users: int = typer.Option(2000, "--users"),
                items: int = typer.Option(300, "--items"), seed: int = typer.Option(42, "--seed")) -> None:
    """Write a small deterministic dataset in the Kaggle layout (for the Docker cluster: --scale fixture).
    Then: steam-rec ingest --env cluster --raw-dir <out>."""
    from steam_rec.common.config import REPO_ROOT
    from steam_rec.ingestion.fixture import make_fixture

    p = Path(out) if Path(out).is_absolute() else REPO_ROOT / out
    typer.echo(json.dumps(make_fixture(p, users, items, seed=seed)))


@app.command("ingest-meta")
def ingest_meta_cmd(env: str = EnvOpt, skip_steamspy: bool = typer.Option(False, "--skip-steamspy"),
                    skip_hf: bool = typer.Option(False, "--skip-hf", help="keep the published HF snapshot"),
                    limit: int = typer.Option(None, "--limit", help="max SteamSpy calls (testing)")) -> None:
    """Enrich game metadata: HF FronkonGames (desc/genres/categories) + SteamSpy tags -> Bronze game_meta."""
    from steam_rec.ingestion.game_meta import ingest_meta
    from steam_rec.storage.store import get_store

    cfg = load_config(env)
    typer.echo(json.dumps(ingest_meta(cfg, get_store(cfg), skip_steamspy, limit, skip_hf)))


@app.command("eda")
def eda_cmd(env: str = EnvOpt, scale: str = typer.Option("full", "--scale")) -> None:
    """M3: EDA over the latest Bronze snapshot -> reports/eda/eda_summary.json"""
    from steam_rec.pipelines.eda import run_eda
    from steam_rec.storage.store import get_store

    cfg = load_config(env, scale)
    rep = run_eda(cfg, get_store(cfg))
    typer.echo(json.dumps(rep["rows"]))


@app.command("eda-time")
def eda_time_cmd(env: str = EnvOpt, scale: str = typer.Option("full", "--scale")) -> None:
    """EDA for the global temporal split: stats per (T_val, T_test) candidate -> reports/eda/eda_time_split.json"""
    from steam_rec.pipelines.eda_time import run_eda_time
    from steam_rec.storage.store import get_store

    cfg = load_config(env, scale)
    rep = run_eda_time(cfg, get_store(cfg))
    typer.echo(json.dumps([{k: c[k] for k in ("t_val", "t_test", "core_users")} for c in rep["candidates"]]))


STAGES = ["silver", "gold", "train", "evaluate", "recommend", "export-inputs", "refit", "stream-als",
          "stream-bundle"]
StagesArg = typer.Argument(..., help=f"one or more of {STAGES} or 'all'")


def _ctx(env: str, scale: str, run_id: str | None):
    from steam_rec.common.run_id import new_run_id
    from steam_rec.pipelines.runner import Ctx
    from steam_rec.storage.store import get_store

    cfg = load_config(env, scale)
    rid = run_id or new_run_id(cfg.config_hash())
    LOG.info("run_id=%s env=%s scale=%s", rid, env, scale)
    return Ctx(cfg, get_store(cfg), rid)


def _stage_fn(name: str):
    from steam_rec.pipelines import gold, modeling, modeling_v3, silver

    return {"silver": silver.run_silver, "gold": gold.run_gold, "train": modeling.run_train,
            "evaluate": modeling.run_evaluate, "recommend": modeling.run_recommend,
            "export-inputs": modeling_v3.run_export_inputs, "refit": modeling_v3.run_refit,
            "stream-als": modeling_v3.run_stream_als, "stream-bundle": modeling_v3.run_stream_bundle}[name]


@app.command("run")
def run_cmd(
    stages: list[str] = StagesArg,
    env: str = EnvOpt, scale: str = ScaleOpt,
    run_id: str = typer.Option(None, "--run-id", help="resume/extend an existing run"),
    force: bool = typer.Option(False, "--force", help="recompute stages even if already done"),
) -> None:
    """Run pipeline stages (idempotent per run_id; finished stages are skipped)."""
    import os

    from steam_rec.pipelines.runner import run_stage

    names = STAGES[:5] if stages == ["all"] else stages
    bad = [s for s in names if s not in STAGES]
    if bad:
        raise typer.BadParameter(f"unknown stages {bad}")
    if env == "cluster" and scale in ("dev", "full") and os.environ.get("STEAM_REC_ALLOW_CLUSTER_HEAVY") != "1":
        # The Docker cluster on the laptop is sized for the fixture; real data needs a VPS (infra/.env.vps).
        raise typer.BadParameter(f"--env cluster --scale {scale} is blocked: set STEAM_REC_ALLOW_CLUSTER_HEAVY=1 "
                                 "on a VPS sized with infra/.env.vps (locally use --scale fixture)")
    if env == "local" and scale in ("dev", "full") and os.environ.get("STEAM_REC_ALLOW_LOCAL_HEAVY") != "1":
        # The 16 GB laptop froze on real-data Spark (2026-11-25): real-scale stages run on Colab only.
        raise typer.BadParameter(f"--env local --scale {scale} is blocked (laptop RAM); run it on Colab, "
                                 "or set STEAM_REC_ALLOW_LOCAL_HEAVY=1 if you really mean it")
    ctx = _ctx(env, scale, run_id)
    for name in names:
        run_stage(ctx, name, _stage_fn(name), force=force)
    typer.echo(json.dumps({"run_id": ctx.run_id, "stages": names}))


@app.command("demo")
def demo_cmd(
    user_id: int = typer.Option(None, "--user-id"),
    tags: str = typer.Option(None, "--tags", help="cold-start: comma-separated tags, e.g. 'RPG,Indie'"),
    model: str = typer.Option(None, "--model", help="any system of the serving bundle (data/serving/v4.1/manifest.json"
                              ", default h1), e.g. h1 | h1_new_hot | sasrec | ease | als_spark | cb_tfidf"),
    exclude: str = typer.Option(None, "--exclude", help="comma-separated app_ids the user already reviewed"),
    k: int = typer.Option(10, "-k"),
    run_id: str = typer.Option(None, "--run-id"),
    env: str = EnvOpt,
    as_json: bool = typer.Option(False, "--json"),
) -> None:
    """Offline recommendations from precomputed artifacts (works with Colab off)."""
    from steam_rec.serving.demo import open_demo, pretty
    from steam_rec.storage.store import get_store

    cfg = load_config(env)
    d = open_demo(cfg, get_store(cfg), run_id, k)
    if user_id is None and not tags:
        raise typer.BadParameter("give --user-id or --tags")
    excl = [int(a) for a in exclude.split(",") if a.strip()] if exclude else None
    if model and model not in d.models + d.legacy_models:
        raise typer.BadParameter(f"--model {model}: available {', '.join(d.models + d.legacy_models)}")
    res = d.for_user(user_id, model, excl) if user_id is not None else d.for_new_user(tags.split(","))
    typer.echo(json.dumps(res, default=str, ensure_ascii=False, indent=2) if as_json else pretty(res))


@app.command("import")
def import_cmd(bundle_dir: str = typer.Option(..., "--bundle-dir"), env: str = EnvOpt) -> None:
    """Verify a Colab bundle (SHA-256) and import it into the lake (SILO)."""
    from pathlib import Path

    from steam_rec.storage.importer import import_bundle
    from steam_rec.storage.store import get_store

    cfg = load_config(env)
    typer.echo(json.dumps(import_bundle(Path(bundle_dir), get_store(cfg))))


RunIdsArg = typer.Argument(None, help="run ids (default: all evaluated runs)")


@app.command("report")
def report_cmd(run_ids: list[str] = RunIdsArg, env: str = EnvOpt,
               out: str = typer.Option("reports/benchmark.md", "--out")) -> None:
    """Write the benchmark report for the given run ids (default: all runs with an evaluate stage)."""
    from steam_rec.common.config import REPO_ROOT
    from steam_rec.evaluation.report import render, run_summary
    from steam_rec.storage.store import get_store

    store = get_store(load_config(env))
    ids = run_ids or sorted({k.split("/")[1] for k in store.list("artifacts/") if k.endswith("stages/evaluate.json")})
    notes = REPO_ROOT / "reports" / "benchmark_notes.md"
    (REPO_ROOT / out).write_text(render([run_summary(store, r) for r in ids])
                                 + (notes.read_text() if notes.exists() else ""))
    typer.echo(f"wrote {out} for {len(ids)} runs")


@app.command("show-config")
def show_config(env: str = EnvOpt, scale: str = ScaleOpt) -> None:
    cfg = load_config(env, scale)
    typer.echo(json.dumps({"config_hash": cfg.config_hash(), **cfg.model_dump(mode="json")}, indent=2))


if __name__ == "__main__":
    app()
