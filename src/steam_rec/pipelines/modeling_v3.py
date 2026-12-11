"""v3 stages: more models on the SAME protocol as v2 (global temporal split, same eval users, same masks).

  export-inputs  (Spark)  positives train+val (+day/order), eval users per split (mask, targets), item texts
  train-gpu      (no Spark, per model)  grid on validation (fit on train); per trial the test top-K of protocol A
                 is stored but NOT scored -> test metrics are computed once, for the selected config only
  evaluate-v3    (no Spark, per model)  A = fit-on-train (selected trial), B = refit on train+val -> test once
  refit          (Spark)  B for the Spark models (popularity, CB TF-IDF, ALS rank 32)
  report-v3      markdown benchmark of every family (val, test A, test B)
"""

from __future__ import annotations

import json
import os
import time
import traceback

import numpy as np
import pandas as pd

from steam_rec.common.logging import LOG, phase
from steam_rec.models import gpu_common as gc
from steam_rec.pipelines.runner import Ctx, StageIncomplete
from steam_rec.storage.arrays import get_npy, get_npz, put_npy

GPU_MODELS = ["pop_recent", "ease", "ials", "cb_emb", "sasrec", "two_tower"]
VAL_SUBSET = 20000   # users used for early stopping of the torch models (subset of the validation users)


def _k(ctx: Ctx) -> int:
    return max(ctx.cfg.eval.k_values)


def _primary(ctx: Ctx) -> str:
    return f"ndcg@{_k(ctx)}"


def _trial_key(params: dict) -> str:
    from steam_rec.pipelines.modeling import _trial_key as tk

    return tk(params)


def _grid(cfgm: dict) -> list[dict]:
    from steam_rec.pipelines.modeling import _grid as g

    fixed = {k: v for k, v in cfgm.items() if k != "grid"}
    return [{**fixed, **p} for p in g(cfgm.get("grid", {}))] or [fixed]


def _grid_key(cfgm: dict, params: dict) -> str:
    return _trial_key({k: params[k] for k in cfgm.get("grid", {})}) or "default"


# ------------------------------------------------------------------ Spark: export
def run_export_inputs(ctx: Ctx) -> dict:
    from pyspark.sql import functions as F

    from steam_rec.pipelines.modeling import _cutoff, _targets

    inter = (ctx.read(ctx.gold("interactions")).filter(F.col("split").isin("train", "val"))
             .select("user_idx", "item_idx", F.col("confidence").cast("float").alias("confidence"),
                     F.datediff("date", F.lit("1970-01-01")).alias("day"),
                     F.xxhash64(F.col("review_id").cast("string")).alias("review_id"), "split"))
    ctx.write(inter.repartition(16), ctx.art("v3", "inputs", "inter"))
    hist = ctx.read(ctx.gold("history"))
    for split in ("val", "test"):
        tg = _targets(ctx, split).withColumnRenamed("items", "targets")
        mask = (hist.join(tg.select("user_idx"), "user_idx")
                .filter(F.col("date") < F.lit(_cutoff(ctx, split)).cast("date"))
                .groupBy("user_idx").agg(F.collect_set("item_idx").alias("mask")))
        ctx.write(tg.join(mask, "user_idx", "left").repartition(4), ctx.art("v3", "inputs", f"eval_{split}"))
    items = ctx.read(ctx.gold("id_map_items"))
    cat = ctx.read(ctx.silver("game_catalog")).join(items, "app_id")
    cols = [c for c in ("title", "tags", "genres", "description") if c in cat.columns]
    ctx.write(cat.select("item_idx", *cols).coalesce(1), ctx.art("v3", "inputs", "items"))
    meta = {"n_users": ctx.read(ctx.gold("id_map_users")).count(), "n_items": items.count(),
            "t_val": ctx.cfg.split.t_val, "t_test": ctx.cfg.split.t_test}
    ctx.put_json(ctx.art("v3", "inputs", "meta.json"), meta)
    return meta


# ------------------------------------------------------------------ data for the GPU stages
class V3Data:
    def __init__(self, ctx: Ctx):
        import pandas as pd

        self.ctx = ctx
        self.meta = ctx.get_json(ctx.art("v3", "inputs", "meta.json"))
        self.n_users, self.n_items = int(self.meta["n_users"]), int(self.meta["n_items"])
        inter = gc.read_parquet(ctx, ctx.art("v3", "inputs", "inter"))
        day = lambda s: int((pd.Timestamp(s) - pd.Timestamp("1970-01-01")).days)
        cols = ["user_idx", "item_idx", "confidence", "day", "review_id"]
        self.fit = {
            "train": gc.FitData(inter.loc[inter["split"] == "train", cols].reset_index(drop=True),
                                self.n_users, self.n_items, day(self.meta["t_val"])),
            "trainval": gc.FitData(inter[cols], self.n_users, self.n_items, day(self.meta["t_test"])),
        }
        self.eval = {s: gc.load_eval(gc.read_parquet(ctx, ctx.art("v3", "inputs", f"eval_{s}")))
                     for s in ("val", "test")}
        LOG.info("v3 data: users=%d items=%d train=%d trainval=%d eval=%s", self.n_users, self.n_items,
                 len(self.fit["train"].inter), len(self.fit["trainval"].inter),
                 {s: len(e.users) for s, e in self.eval.items()})
        self._emb = None

    def item_emb(self) -> np.ndarray:
        key = self.ctx.art("v3", "cb_emb", "item_emb.npy")
        if self._emb is None and self.ctx.store.exists(key):
            self._emb = get_npy(self.ctx.store, key)
        if self._emb is None:
            from steam_rec.models.cb_emb import embed, item_text

            items = gc.read_parquet(self.ctx, self.ctx.art("v3", "inputs", "items")).set_index("item_idx")
            items = items.reindex(range(self.n_items))
            with phase("v3.embed_items"):
                emb, name = embed(item_text(items.reset_index()))
            put_npy(self.ctx.store, key, emb)
            self.ctx.put_json(self.ctx.art("v3", "cb_emb", "model.json"), {"model": name, "dim": int(emb.shape[1])})
            self._emb = emb
        return self._emb

    def hooks(self, model: str) -> dict:
        h: dict = {}
        if model == "cb_emb":
            h["x_tag"] = get_npz(self.ctx.store, self.ctx.art("models", "cb_x_tag.npz"))
            h["emb"] = self.item_emb()
        if model == "two_tower":
            try:
                h["emb"] = self.item_emb()
            except Exception as e:  # noqa: BLE001 - content is optional for the two-tower
                LOG.warning("two_tower without content features: %s", e)
        return h


_DATA: dict = {}


def _data(ctx: Ctx) -> V3Data:
    if ctx.run_id not in _DATA:
        _DATA[ctx.run_id] = V3Data(ctx)
    return _DATA[ctx.run_id]


def _module(model: str):
    import importlib

    return importlib.import_module(f"steam_rec.models.{model}")


# ------------------------------------------------------------------ train-gpu
def run_train_gpu(ctx: Ctx, model: str) -> dict:
    """Grid on validation. Resumable per trial (v3/trials/<model>_<key>.json); STEAM_REC_MAX_FITS caps new fits
    per invocation (the stage stays incomplete until the grid is done)."""
    d, k, primary = _data(ctx), _k(ctx), _primary(ctx)
    cfgm = dict(ctx.cfg.model[model])
    trial = lambda key: ctx.art("v3", "trials", f"{model}_{key}.json")
    budget = int(os.environ.get("STEAM_REC_MAX_FITS", "1000"))
    grid = _grid(cfgm)
    val_sub = d.eval["val"].subset(VAL_SUBSET, seed=7)
    for params in grid:
        key = _grid_key(cfgm, params)
        if ctx.store.exists(trial(key)):
            continue
        if budget <= 0:
            raise StageIncomplete(f"{model}: grid incomplete, re-run train-gpu")
        budget -= 1
        hooks = d.hooks(model)
        hooks["val_eval"] = lambda fn: gc.ndcg_quick(gc.recommend(fn, val_sub, k), val_sub.targets, k)
        t0, score = time.time(), None
        try:
            with phase(f"v3.{model}.fit", key=key):
                score = _module(model).fit(d.fit["train"], params, hooks)
            fit_s = time.time() - t0
            val = gc.metrics_np(gc.recommend(score, d.eval["val"], k), d.eval["val"].targets,
                                ctx.cfg.eval.k_values, d.n_items)
            put_npy(ctx.store, ctx.art("v3", "topk", f"{model}_{key}_testA.npy"),
                    gc.recommend(score, d.eval["test"], k))
            rec = {"params": params, "key": key, "val": val, "fit_s": round(fit_s, 1),
                   "extra": hooks.get("extra", {})}
            LOG.info("v3 %s %s %s=%.5f (%.0fs)", model, key, primary, val[primary], fit_s)
        except Exception as e:  # noqa: BLE001 - one failing trial must not kill the grid
            LOG.error("v3 %s %s failed: %s", model, key, e)
            rec = {"params": params, "key": key, "error": f"{type(e).__name__}: {e}",
                   "traceback": traceback.format_exc()[-4000:]}
        ctx.put_json(trial(key), rec)
        del score
        _free()
    rows = [ctx.get_json(trial(_grid_key(cfgm, p))) for p in grid]
    ok = [r for r in rows if "val" in r]
    if not ok:
        raise RuntimeError(f"{model}: every trial failed: {[r.get('error') for r in rows]}")
    _free(ctx)
    best = max(ok, key=lambda r: r["val"][primary])
    ctx.put_json(ctx.art("v3", "selection", f"{model}.json"), best)
    return {"best": best["key"], primary: best["val"][primary], "trials": len(rows), "failed": len(rows) - len(ok)}


def _free(ctx: Ctx | None = None) -> None:
    """Drop big per-model caches (EASE Gram matrix: n_items² floats on the GPU) before the next model."""
    import gc as pygc

    if ctx is not None and ctx.run_id in _DATA:
        for fd in _DATA[ctx.run_id].fit.values():
            for key in ("gram_gpu", "gram_np"):
                fd._cache.pop(key, None)

    pygc.collect()
    if gc.torch is not None and gc.torch.cuda.is_available():
        gc.torch.cuda.empty_cache()


# ------------------------------------------------------------------ evaluate-v3
def run_evaluate_v3(ctx: Ctx, model: str) -> dict:
    d = _data(ctx)
    sel = ctx.get_json(ctx.art("v3", "selection", f"{model}.json"))
    es, ks = d.eval["test"], ctx.cfg.eval.k_values
    out = {"params": sel["params"], "key": sel["key"], "val": sel["val"]}
    items_a = get_npy(ctx.store, ctx.art("v3", "topk", f"{model}_{sel['key']}_testA.npy"))
    out["A"] = gc.metrics_np(items_a, es.targets, ks, d.n_items)
    _, out["B"], out["refit_s"] = _refit_topk(ctx, model, sel)
    ctx.put_json(ctx.art("v3", "test", f"{model}.json"), out)
    LOG.info("TEST v3 %-10s A %s | B %s", model, out["A"][_primary(ctx)], out["B"][_primary(ctx)])
    _free(ctx)
    return {"A": out["A"][_primary(ctx)], "B": out["B"][_primary(ctx)]}


def _refit_topk(ctx: Ctx, model: str, sel: dict) -> tuple[np.ndarray, dict, float]:
    """Protocol B: refit the selected config on train+val, top-K for the test users (mask = history before t_test).
    Returns (items [n_test_users, K] int32 with -1 pad, test metrics, refit seconds)."""
    d, k = _data(ctx), _k(ctx)
    es = d.eval["test"]
    hooks = d.hooks(model)
    if "epochs" in sel.get("extra", {}):
        hooks["epochs"] = int(sel["extra"]["epochs"])        # torch models: same epoch count as selected on val
    t0 = time.time()
    with phase(f"v3.{model}.refit"):
        score = _module(model).fit(d.fit["trainval"], sel["params"], hooks)
    refit_s = round(time.time() - t0, 1)
    items = gc.recommend(score, es, k)
    del score
    return items, gc.metrics_np(items, es.targets, ctx.cfg.eval.k_values, d.n_items), refit_s


# ------------------------------------------------------------------ Spark refit (protocol B for v2 models)
def run_refit(ctx: Ctx) -> dict:
    from steam_rec.models import als as als_m
    from steam_rec.models.popularity import fit_popularity
    from steam_rec.models.scoring import user_inputs
    from steam_rec.pipelines.modeling import _cutoff, _eval, _n_items, _targets

    n_items, splits = _n_items(ctx), ("train", "val")
    sel = ctx.get_json(ctx.art("models", "selection.json"))
    inp = user_inputs(ctx, _targets(ctx, "test"), _cutoff(ctx, "test"), hist_splits=splits).checkpoint(eager=True)
    out = {"_protocol": "B: refit on train+val, history train+val, scored on test once"}
    with phase("refit.popularity"):
        out["popularity"] = _eval(ctx, inp, "pop", fit_popularity(ctx, n_items, splits), "test", n_items)
    with phase("refit.cb"):  # item-item similarity is interaction-free; only the user history changes
        out["cb"] = _eval(ctx, inp, "cb", get_npz(ctx.store, ctx.art("models", "cb_item_knn.npz")), "test", n_items)
    with phase("refit.als", **sel["als"]):
        model = als_m.fit_als(ctx, sel["als"], splits)
        out["als"] = _eval(ctx, als_m.with_user_factors(inp, model), "als", als_m.item_factors(model, n_items),
                           "test", n_items)
    ctx.put_json(ctx.art("metrics", "test_refit.json"), out)
    return {m: out[m][_primary(ctx)] for m in ("popularity", "cb", "als")}


# ------------------------------------------------------------------ stream export (Kafka replay of the test window)
# Top-K of protocol B (fit on data before t_test, mask = everything reviewed before t_test) for the test users of
# the benchmark: the snapshot a deployed system would serve on t_test. The streaming branch only looks it up.
STREAM_MODELS = ["sasrec", "ease", "pop_recent", "als"]   # GPU models via stream-topk, Spark ALS via stream-als
STREAM_TOL = 0.005                                         # |recall@K - benchmark B| above this is logged


def _eval_test(ctx: Ctx) -> gc.EvalSet:
    return gc.load_eval(gc.read_parquet(ctx, ctx.art("v3", "inputs", "eval_test")))


def _stream_check(ctx: Ctx, model: str, params: dict, met: dict, ref: dict, refit_s: float) -> dict:
    r = f"recall@{_k(ctx)}"
    diff = round(met[r] - ref[r], 6)
    if abs(diff) > STREAM_TOL:
        LOG.warning("stream %s: %s %.4f differs from benchmark B %.4f", model, r, met[r], ref[r])
    out = {"model": model, "params": params, "metrics": met, f"diff_{r}": diff, "refit_s": refit_s,
           "benchmark_B": {r: ref[r], _primary(ctx): ref[_primary(ctx)]}}
    ctx.put_json(ctx.art("v3", "stream", f"{model}.json"), out)
    return {r: met[r], f"diff_{r}": diff}


def run_stream_topk(ctx: Ctx, model: str) -> dict:
    """GPU models: refit on train+val (selected config) -> v3/stream/<model>.npy, rows aligned with eval_test users."""
    sel = ctx.get_json(ctx.art("v3", "selection", f"{model}.json"))
    items, met, refit_s = _refit_topk(ctx, model, sel)
    _free(ctx)
    put_npy(ctx.store, ctx.art("v3", "stream", f"{model}.npy"), items)
    ref = ctx.get_json(ctx.art("v3", "test", f"{model}.json"))["B"]
    return _stream_check(ctx, model, sel["params"], met, ref, refit_s)


def _align(users: np.ndarray, rec_users, rec_items, k: int) -> np.ndarray:
    """Spark top-K rows (any order) -> [len(users), k] int32 aligned with `users`, -1 pad (users without a row too)."""
    pos = {int(u): i for i, u in enumerate(users)}
    out = np.full((len(users), k), -1, np.int32)
    for u, its in zip(rec_users, rec_items, strict=True):
        its = list(its)[:k]
        if its:
            out[pos[int(u)], :len(its)] = its
    return out


def run_stream_als(ctx: Ctx) -> dict:
    """Spark ALS (v2 model, selected rank): refit on train+val like `run_refit`, keep the top-K this time."""
    from steam_rec.models import als as als_m
    from steam_rec.models.scoring import topk, user_inputs
    from steam_rec.pipelines.modeling import _cutoff, _n_items, _targets

    k, splits, es = _k(ctx), ("train", "val"), _eval_test(ctx)
    n_items = _n_items(ctx)
    sel = ctx.get_json(ctx.art("models", "selection.json"))["als"]
    inp = user_inputs(ctx, _targets(ctx, "test"), _cutoff(ctx, "test"), hist_splits=splits).checkpoint(eager=True)
    t0 = time.time()
    with phase("stream.als.refit", **sel):
        model = als_m.fit_als(ctx, sel, splits)
    refit_s = round(time.time() - t0, 1)
    with phase("stream.als.topk"):
        recs = topk(als_m.with_user_factors(inp, model), "als", als_m.item_factors(model, n_items), k).select(
            "user_idx", "items").toPandas()
    items = _align(es.users, recs["user_idx"], recs["items"], k)
    put_npy(ctx.store, ctx.art("v3", "stream", "als.npy"), items)
    met = gc.metrics_np(items, es.targets, ctx.cfg.eval.k_values, n_items)
    ref = ctx.get_json(ctx.art("metrics", "test_refit.json"))["als"]
    return _stream_check(ctx, "als", sel, met, ref, refit_s)


def _topk_frame(users: np.ndarray, items: np.ndarray, user_ids: pd.Series, app_ids: pd.Series,
                model: str) -> pd.DataFrame:
    """[n, k] item_idx (-1 pad) -> long rows user_id, app_id, rank (1..k), model. user_ids / app_ids: Series indexed
    by user_idx / item_idx (a missing id raises: the maps come from the same gold run)."""
    n, k = items.shape
    u = np.repeat(np.asarray(users, np.int64), k)
    it = items.reshape(-1).astype(np.int64)
    rank = np.tile(np.arange(1, k + 1, dtype=np.int16), n)
    keep = it >= 0
    return pd.DataFrame({"user_id": user_ids.loc[u[keep]].to_numpy(np.int64),
                         "app_id": app_ids.loc[it[keep]].to_numpy(np.int32),
                         "rank": rank[keep], "model": model})


STREAM_FILES = ("topk_stream.parquet", "catalog.parquet")


def write_stream_bundle(ctx: Ctx, parts: tuple[str, ...], frames: list[pd.DataFrame], cat: pd.DataFrame,
                        protocol: str, models: dict, extra: dict | None = None) -> dict:
    """artifacts/<run>/<parts>/: topk_stream.parquet (user_id, app_id, rank, model, run_id), catalog.parquet and
    stream_manifest.json (SHA-256 per file). Shared by the v3 and v4.1 exports, read by the Kafka branch."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    from steam_rec.common.run_id import git_commit
    from steam_rec.storage.store import sha256_file

    topk = pd.concat(frames, ignore_index=True).sort_values(["model", "user_id", "rank"], kind="stable")
    topk["run_id"] = ctx.run_id
    out = gc.lake_path(ctx, ctx.art(*parts))
    out.mkdir(parents=True, exist_ok=True)
    schema = pa.schema([("user_id", pa.int64()), ("app_id", pa.int32()), ("rank", pa.int16()),
                        ("model", pa.string()), ("run_id", pa.string())])   # explicit: pandas 3 strings -> large_string
    pq.write_table(pa.Table.from_pandas(topk[schema.names], schema=schema, preserve_index=False),
                   out / "topk_stream.parquet", compression="zstd")
    pq.write_table(pa.Table.from_pandas(cat, preserve_index=False), out / "catalog.parquet", compression="zstd")
    files = {f: {"sha256": sha256_file(out / f), "bytes": (out / f).stat().st_size} for f in STREAM_FILES}
    man = {"run_id": ctx.run_id, "git_commit": git_commit(), **(extra or {}), "protocol": protocol,
           "columns": {"user_id": "int64", "app_id": "int32", "rank": "int16 (1..K)", "model": "string",
                       "run_id": "string"},
           "models": models, "catalog_rows": len(cat), "files": files}
    ctx.put_json(ctx.art(*parts, "stream_manifest.json"), man)
    return {"rows": len(topk), "models": {m: v["users"] for m, v in models.items()},
            "mb": round(files["topk_stream.parquet"]["bytes"] / 1e6, 1)}


def run_stream_bundle(ctx: Ctx) -> dict:
    """artifacts/<run>/stream/: topk_stream.parquet, catalog.parquet, stream_manifest.json (published to HF)."""
    users = _eval_test(ctx).users
    umap = ctx.read(ctx.gold("id_map_users")).select("user_idx", "user_id").toPandas()
    imap = ctx.read(ctx.gold("id_map_items")).select("item_idx", "app_id").toPandas()
    user_ids, app_ids = umap.set_index("user_idx")["user_id"], imap.set_index("item_idx")["app_id"]
    frames, models = [], {}
    for m in STREAM_MODELS:
        df = _topk_frame(users, get_npy(ctx.store, ctx.art("v3", "stream", f"{m}.npy")), user_ids, app_ids, m)
        info = ctx.get_json(ctx.art("v3", "stream", f"{m}.json"))
        models[m] = {"params": info["params"], "test_metrics": info["metrics"], "rows": len(df),
                     "users": int(df["user_id"].nunique())}
        frames.append(df)
    cat = (ctx.read(ctx.silver("game_catalog")).join(ctx.read(ctx.gold("id_map_items")), "app_id")
           .select("app_id", "title", "rating", "positive_ratio", "price_final", "tags").toPandas())
    protocol = (f"B: fit on train+val (< {ctx.cfg.split.t_test}), mask = items reviewed before "
                f"{ctx.cfg.split.t_test}, top-{_k(ctx)} for the {len(users)} test users of the benchmark")
    return write_stream_bundle(ctx, ("stream",), frames, cat, protocol, models)


# ------------------------------------------------------------------ report
def report_v3(ctx: Ctx) -> str:
    p, k = _primary(ctx), _k(ctx)
    r = f"recall@{k}"
    rows = []
    get = lambda key: ctx.get_json(key) if ctx.store.exists(key) else None
    val2, a2, b2 = (get(ctx.art("metrics", f)) for f in ("validation.json", "test.json", "test_refit.json"))
    for m in ("popularity", "cb", "als"):
        bv = max((x["val"] for x in (val2 or {}).get(m, [])), key=lambda v: v[p], default=None)
        rows.append((m + " (Spark)", bv, (a2 or {}).get(m), (b2 or {}).get(m), "", ""))
    for m in GPU_MODELS:
        t = get(ctx.art("v3", "test", f"{m}.json"))
        s = get(ctx.art("v3", "selection", f"{m}.json"))
        if t is None and s is None:
            rows.append((m, None, None, None, "not run", ""))
            continue
        src = t or {"params": s["params"], "val": s["val"]}
        rows.append((m, src["val"], (t or {}).get("A"), (t or {}).get("B"),
                     json.dumps({kk: v for kk, v in src["params"].items() if kk in ctx.cfg.model[m].get("grid", {})}),
                     f"{(s or {}).get('fit_s', '')}s"))
    f = lambda m, key: f"{m[key]:.4f}" if m else "—"
    out = [f"# Benchmark v3 — run `{ctx.run_id}`", "",
           (f"Protocol: global temporal split (train < {ctx.cfg.split.t_val} ≤ val < {ctx.cfg.split.t_test} ≤ test), "
           "same eval users and masks as v2. Config selected on validation; test evaluated once."),
           "**A** = fit on train (comparable with v2). **B** = refit on train+val, history train+val.", "",
           f"| Model | val {p} | test A {r} | test A {p} | test B {r} | test B {p} | selected | fit |",
           "|---|---|---|---|---|---|---|---|"]
    for name, v, a, b, params, fit in rows:
        out.append(f"| {name} | {f(v, p)} | {f(a, r)} | {f(a, p)} | {f(b, r)} | {f(b, p)} | {params} | {fit} |")
    out += ["", "## Grid on validation", ""]
    for m in GPU_MODELS:
        keys = [x for x in ctx.store.list(ctx.art("v3", "trials")) if x.rsplit("/", 1)[-1].startswith(m + "_")]
        for key in keys:
            t = ctx.get_json(key)
            res = f"{t['val'][p]:.4f}" if "val" in t else f"FAILED: {t.get('error', '')[:120]}"
            out.append(f"- `{m}` `{t['key']}`: {p} = {res} ({t.get('fit_s', '?')}s)")
    return "\n".join(out) + "\n"
