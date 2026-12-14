"""v4-legacy: the three Spark-era models (v2) re-run on the v4.1 protocol B, so they sit in the same benchmark and
serving bundle as the GPU models.

Same users (the union of the v4 test views), same mask (everything reviewed before t_test), same item index and K
as eval_v4; fit window train+val. Output = protocol-B test candidates in the v4 format (v4/cand/<m>_B_test.npz),
so v4-report and v4-serving treat them like every other model.

- popularity_all: positives per item over train+val (models.popularity.fit_popularity, all time).
- cb_tfidf:       the v2 item-kNN of the run (models/cb_item_knn.npz, interaction-free, so no refit) applied to the
                  user's train+val history with confidence weights (scoring.user_inputs, the exact v3 refit input).
- als_spark:      Spark implicit ALS refit on train+val with the selected v2 config (models/selection.json).

Gate: the warm view (= the v3 eval users) must reproduce the v3 protocol-B numbers (metrics/test_refit.json):
popularity and CB to 1e-5; Spark ALS is not deterministic across block layouts, so a gap up to 0.002 is accepted
and a larger one is reported, not raised."""

from __future__ import annotations

import time

import numpy as np

from steam_rec.common.logging import LOG, phase
from steam_rec.evaluation import bootstrap as bs
from steam_rec.pipelines import eval_v4 as v4
from steam_rec.pipelines.runner import Ctx

LEGACY = ["popularity_all", "cb_tfidf", "als_spark"]
V3_NAME = {"popularity_all": "popularity", "cb_tfidf": "cb", "als_spark": "als"}
TOL = {"popularity_all": 1e-5, "cb_tfidf": 1e-5, "als_spark": 0.002}


def _users_df(ctx: Ctx):
    return ctx.read(ctx.art(v4.NS, "inputs", "eval_test")).select("user_idx")


def _hist_csr(ctx: Ctx, users: np.ndarray, n_items: int):
    """Train+val positives with confidence of `users` (rows in that order), from scoring.user_inputs (v3 refit)."""
    from scipy import sparse

    from steam_rec.models.scoring import user_inputs

    inp = user_inputs(ctx, _users_df(ctx), ctx.cfg.split.t_test, hist_splits=("train", "val"))
    pdf = inp.select("user_idx", "hist_items", "hist_w").toPandas()
    pos = {int(u): i for i, u in enumerate(users)}
    rows, cols, vals = [], [], []
    for u, its, ws in zip(pdf["user_idx"], pdf["hist_items"], pdf["hist_w"], strict=True):
        if its is None or len(its) == 0:
            continue
        rows += [pos[int(u)]] * len(its)
        cols += list(its)
        vals += list(ws)
    # duplicates are summed, exactly like the CSR that scoring.topk builds per batch
    return sparse.csr_matrix((np.asarray(vals, np.float32), (rows, cols)), shape=(len(users), n_items))


def _score_fn(ctx: Ctx, model: str, users: np.ndarray, n_items: int):
    """score(user_idx batch) -> [batch, n_items] float32 (−inf = not recommendable)."""
    pos = {int(u): i for i, u in enumerate(users)}
    rows = lambda batch: np.array([pos[int(u)] for u in batch], np.int64)
    if model == "popularity_all":
        from steam_rec.models.popularity import fit_popularity

        pop = fit_popularity(ctx, n_items, ("train", "val")).astype(np.float32)
        return lambda batch: np.broadcast_to(pop, (len(batch), n_items))
    if model == "cb_tfidf":
        from steam_rec.storage.arrays import get_npz

        knn = get_npz(ctx.store, ctx.art("models", "cb_item_knn.npz")).astype(np.float32)
        h = _hist_csr(ctx, users, n_items)

        def cb(batch):
            s = np.asarray((h[rows(batch)] @ knn).todense(), np.float32)
            s[s <= 0] = -np.inf   # zero-score items carry no signal -> not recommendable (as in v2)
            return s
        return cb
    if model == "als_spark":
        from steam_rec.models import als as als_m

        sel = ctx.get_json(ctx.art("models", "selection.json"))["als"]
        fit = als_m.fit_als(ctx, sel, ("train", "val"))
        v = als_m.item_factors(fit, n_items)
        uf = als_m.with_user_factors(_users_df(ctx), fit).toPandas()
        u = np.zeros((len(users), fit.rank), np.float32)   # users without factors keep 0 (as in v2 scoring)
        for uid, f in zip(uf["user_idx"], uf["features"], strict=True):
            if f is not None:
                u[pos[int(uid)]] = f
        return lambda batch: u[rows(batch)] @ v.T
    raise ValueError(model)


def run_v4_legacy(ctx: Ctx, model: str) -> dict:
    d = v4._v4(ctx)
    sp = d.split["test"]
    key = v4._cand_key(ctx, model, "B", "test")
    info_key = ctx.art(v4.NS, "fit", f"{model}_B.json")
    if ctx.store.exists(info_key) and ctx.store.exists(key):
        return ctx.get_json(info_key)
    t0 = time.time()
    with phase(f"v4.legacy.{model}"):
        score = _score_fn(ctx, model, sp.users, d.n_items)
        c = v4.candidates(score, sp, d.n_items, d.unavail["test"])
    v4.save_cand(ctx, key, c)
    top = v4.own_top(c)
    info = {"model": model, "fit_s": round(time.time() - t0, 1),
            "test": {v: float(bs.per_user(top[r], t, v4.K)[f"ndcg@{v4.K}"].mean()) if len(r) else None
                     for v in ("warm", "full", "cold") for r, t in [sp.view(v)]}}
    ref_key = ctx.art("metrics", "test_refit.json")
    if not v4.DRY and ctx.store.exists(ref_key):
        ref = ctx.get_json(ref_key)[V3_NAME[model]][f"ndcg@{v4.K}"]
        diff = info["test"]["warm"] - ref
        info["v3_gate"] = {"v3_B_warm": ref, "v4_B_warm": info["test"]["warm"], "diff": diff,
                           "tol": TOL[model], "ok": abs(diff) <= TOL[model]}
        if not info["v3_gate"]["ok"]:
            LOG.warning("v4 legacy %s does not reproduce v3 B warm: %s", model, info["v3_gate"])
            if model != "als_spark":   # deterministic models: a gap is a bug (info not written -> re-run redoes it)
                raise RuntimeError(f"v4 legacy {model} does not reproduce v3 B warm: {info['v3_gate']}")
    ctx.put_json(info_key, info)
    LOG.info("v4 legacy %s %s", model, info)
    return info
