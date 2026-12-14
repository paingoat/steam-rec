"""v4: warm-only / full / cold-only evaluation, bootstrap CIs and hybrid variants (run on the v3 run's lake).

Definitions (fixed before looking at test):
- indexed items = the Gold item index (train k-core). Cold item = catalog game outside the index that is available
  before the split's cut-off (avail = min(release date, first review)); `new` = no positive review before t_val,
  otherwise `tail`. Items appended after the indexed ones: item_idx n_items.. (the "extended" space).
- users = Gold (core) users. Targets = positive reviews in the split window over the extended space; items not
  available at the cut-off are dropped (counted). Mask = everything the user reviewed before the cut-off.
- views per split (same Gold hash sample rule, xxhash64(user_idx, seed) order): warm = users with >=1 warm target
  (test: exactly the v3/v2 eval users), targets warm; full = users with >=1 target, all targets; cold = users with
  >=1 cold target, cold targets. Each model scores the union of the three user sets once.
- protocol A = fit on train (val + test candidates), B = refit on train+val (test candidates).
Candidates per (model, protocol, split): top-LW indexed items and, for content-capable models, top-LC cold items,
with scores, in v4/cand/. Hybrids and the report only read candidates (cheap, re-runnable)."""

from __future__ import annotations

import os
import time

import numpy as np
import pandas as pd

from steam_rec.common.logging import LOG, phase
from steam_rec.evaluation import bootstrap as bs
from steam_rec.models import gpu_common as gc
from steam_rec.pipelines import modeling_v3 as v3
from steam_rec.pipelines.runner import Ctx

DRY = os.environ.get("STEAM_REC_V4_DRY") == "1"
NS = "v4dry" if DRY else "v4"
K = 20
LW, LC = 50, 20
VAL_USERS = 2000 if DRY else 20000
COLD_SOURCES = ["cb_ext", "cb_emb_ext", "two_tower", "two_tower_cold", "two_tower_cold_fx", "pop_recent_ext"]
V4_MODELS = ["sasrec", "ease", "cb_ext", "two_tower_cold", "pop_recent_ext", "pop_recent", "ials",
             "two_tower", "cb_emb_ext", "two_tower_cold_fx"]
LEGACY_MODELS = ["popularity_all", "cb_tfidf", "als_spark"]   # v2 Spark models, protocol B only (eval_v4_legacy)
CAND_MODELS = V4_MODELS + LEGACY_MODELS
NEW = {"cb_ext": {"w_tag": 1.0, "w_emb": 0.5}, "pop_recent_ext": {"days": 30}}
SAVE_STATE = {"two_tower", "two_tower_cold_fx", "sasrec"}   # torch weights kept (v4/weights/) when these are fit
REF = "sasrec"
# hybrid grids (validation, protocol A)
H1_EASE, H1_TT = (0.0, 0.25, 0.5, 1.0), (0.0, 0.25, 0.5)
H2_M = (1, 2, 3, 4, 6)
H3_BETA = (0.1, 0.2, 0.35, 0.5, 0.75, 1.0, 1.25, 1.5, 2.0, 3.0)
H5_MMAX = (2, 4, 6, 10)
NEW_HOT_D = (30, 60, 90)          # "new release" = first positive review within D days before the cut-off
NEW_HOT_DAYS = 30                 # popularity window of the new_hot list
REL_WINDOW = 180                  # H5: share of a user's history released within this many days before the cut-off
WARM_FLOOR = 0.98                 # selection rule: val warm ndcg >= WARM_FLOOR x SASRec


def _day(s) -> int:
    return int((pd.Timestamp(s) - pd.Timestamp("1970-01-01")).days)


# ------------------------------------------------------------------ v4-targets (Spark)
def run_v4_targets(ctx: Ctx) -> dict:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    from steam_rec.pipelines.gold import HASH_BUCKETS

    cfg = ctx.cfg
    t_val, t_test = cfg.split.t_val, cfg.split.t_test
    n_test = 2000 if DRY else cfg.eval.max_eval_users
    items = ctx.read(ctx.gold("id_map_items")).select("item_idx", "app_id")
    n_items = items.count()
    users = ctx.read(ctx.gold("id_map_users")).select("user_idx", "user_id")
    recs = ctx.read(ctx.silver("recommendations")).select("user_id", "app_id", "date", "is_recommended")
    cat = ctx.read(ctx.silver("game_catalog"))
    first = recs.groupBy("app_id").agg(
        F.min("date").alias("first_review"),
        F.sum(F.when(F.col("is_recommended") & (F.col("date") < F.lit(t_val).cast("date")), 1).otherwise(0))
        .alias("train_pos"))
    cold = (cat.select("app_id", F.col("date_release").cast("date").alias("date_release"))
            .join(items, "app_id", "left_anti").join(first, "app_id", "left")
            .withColumn("avail", F.least("date_release", "first_review"))
            .filter(F.col("avail").isNotNull() & (F.col("avail") < F.lit(t_test).cast("date")))
            .withColumn("item_idx", (F.row_number().over(Window.orderBy("app_id")) - 1 + F.lit(n_items)).cast("int"))
            .withColumn("new", F.coalesce(F.col("train_pos"), F.lit(0)) == 0)
            .select("item_idx", "app_id", "avail", "new", F.lit(True).alias("cold")))
    core = items.select("item_idx", "app_id", F.lit(None).cast("date").alias("avail"), F.lit(False).alias("new"),
                        F.lit(False).alias("cold"))
    ext = core.unionByName(cold)
    cols = [c for c in ("title", "tags", "genres", "description") if c in cat.columns]
    ctx.write(ext.join(cat.select("app_id", *cols), "app_id", "left").coalesce(1), ctx.art(NS, "inputs", "items"))
    ext = ctx.read(ctx.art(NS, "inputs", "items")).select("item_idx", "app_id", "avail", "cold")
    n_ext = ext.count()

    # daily positives of ALL users over the extended space (popularity of cold items included)
    daily = (recs.filter("is_recommended").join(ext.select("item_idx", "app_id"), "app_id")
             .groupBy("item_idx", F.datediff("date", F.lit("1970-01-01")).alias("day")).agg(F.count("*").alias("n")))
    ctx.write(daily.coalesce(1), ctx.art(NS, "inputs", "daily"))

    r = recs.join(users, "user_id").join(ext, "app_id")
    h = F.pmod(F.xxhash64("user_idx", F.lit(cfg.scale.sample_seed)), F.lit(HASH_BUCKETS))
    stats = {"n_items": n_items, "n_ext": n_ext, "t_val": t_val, "t_test": t_test}
    for split, lo, hi, n in (("val", t_val, t_test, VAL_USERS), ("test", t_test, None, n_test)):
        lo_d = F.lit(lo).cast("date")
        win = r.filter(F.col("is_recommended") & (F.col("date") >= lo_d))
        if hi:
            win = win.filter(F.col("date") < F.lit(hi).cast("date"))
        stats[f"{split}_dropped_unavailable"] = win.filter(F.col("avail") >= lo_d).count()
        win = win.filter(F.col("avail").isNull() | (F.col("avail") < lo_d))
        tg = (win.groupBy("user_idx").agg(F.sort_array(F.collect_set("item_idx")).alias("t"))
              .withColumn("t_warm", F.filter("t", lambda x: x < n_items))
              .withColumn("t_cold", F.filter("t", lambda x: x >= n_items)).withColumn("_h", h))
        pick = {}
        for view, cond in (("warm", F.size("t_warm") > 0), ("full", F.size("t") > 0), ("cold", F.size("t_cold") > 0)):
            pick[view] = (tg.filter(cond).orderBy("_h", "user_idx").limit(n)
                          .select("user_idx", F.lit(True).alias(f"in_{view}")))
            stats[f"{split}_{view}_candidates"] = tg.filter(cond).count()
        sel = pick["warm"].join(pick["full"], "user_idx", "full").join(pick["cold"], "user_idx", "full").fillna(False)
        mask = (r.filter(F.col("date") < lo_d).join(sel.select("user_idx"), "user_idx")
                .groupBy("user_idx").agg(F.collect_set("item_idx").alias("mask")))
        out = sel.join(tg.select("user_idx", "t_warm", "t_cold"), "user_idx").join(mask, "user_idx", "left")
        ctx.write(out.repartition(4), ctx.art(NS, "inputs", f"eval_{split}"))
        ev = ctx.read(ctx.art(NS, "inputs", f"eval_{split}"))
        for view in ("warm", "full", "cold"):
            stats[f"{split}_{view}_users"] = ev.filter(f"in_{view}").count()
        stats[f"{split}_union_users"] = ev.count()
        stats[f"{split}_cold_targets"] = ev.select(F.sum(F.size("t_cold"))).first()[0]
        stats[f"{split}_warm_targets"] = ev.select(F.sum(F.size("t_warm"))).first()[0]
    ctx.put_json(ctx.art(NS, "inputs", "meta.json"), stats)
    LOG.info("v4 targets: %s", stats)
    return stats


# ------------------------------------------------------------------ data for the numpy / torch stages
class Split:
    def __init__(self, df: pd.DataFrame, n_items: int):
        df = df.sort_values("user_idx").reset_index(drop=True)
        arr = lambda v: np.asarray(v if v is not None else [], np.int64)
        self.users = df["user_idx"].to_numpy(np.int32)
        self.masks = [arr(m) for m in df["mask"]]
        self.t_warm = [arr(t) for t in df["t_warm"]]
        self.t_cold = [arr(t) for t in df["t_cold"]]
        self.flags = {v: df[f"in_{v}"].fillna(False).to_numpy(bool) for v in ("warm", "full", "cold")}
        self.n_items = n_items

    def view(self, name: str, new: np.ndarray | None = None) -> tuple[np.ndarray, list[np.ndarray]]:
        """(row indices, targets) of a view: warm | full | cold | cold_new | cold_tail."""
        if name == "warm":
            rows = np.flatnonzero(self.flags["warm"])
            return rows, [self.t_warm[i] for i in rows]
        if name == "full":
            rows = np.flatnonzero(self.flags["full"])
            return rows, [np.concatenate([self.t_warm[i], self.t_cold[i]]) for i in rows]
        rows = np.flatnonzero(self.flags["cold"])
        tg = [self.t_cold[i] for i in rows]
        if name in ("cold_new", "cold_tail"):
            want = name == "cold_new"
            tg = [t[new[t - self.n_items] == want] for t in tg]
            keep = np.array([len(t) > 0 for t in tg], bool)
            rows, tg = rows[keep], [t for t, k in zip(tg, keep, strict=True) if k]
        return rows, tg


class V4Data:
    def __init__(self, ctx: Ctx):
        self.ctx = ctx
        self.d3 = v3._data(ctx)
        self.meta = ctx.get_json(ctx.art(NS, "inputs", "meta.json"))
        self.n_items, self.n_ext = int(self.meta["n_items"]), int(self.meta["n_ext"])
        assert self.n_items == self.d3.n_items, "v4 item index differs from the v3 inputs"
        it = gc.read_parquet(ctx, ctx.art(NS, "inputs", "items")).sort_values("item_idx").reset_index(drop=True)
        assert len(it) == self.n_ext and (it["item_idx"].to_numpy() == np.arange(self.n_ext)).all()
        self.items = it
        cold = it.iloc[self.n_items:]
        self.new = cold["new"].fillna(False).to_numpy(bool)
        avail = pd.to_datetime(cold["avail"])
        self.avail_day = ((avail - pd.Timestamp("1970-01-01")).dt.days).to_numpy(np.int64)
        self.cut = {"val": _day(self.meta["t_val"]), "test": _day(self.meta["t_test"])}
        self.unavail = {s: np.flatnonzero(self.avail_day >= c) for s, c in self.cut.items()}
        self.split = {s: Split(gc.read_parquet(ctx, ctx.art(NS, "inputs", f"eval_{s}")), self.n_items)
                      for s in ("val", "test")}
        self._emb = None
        LOG.info("v4 data: items=%d ext=%d users=%s", self.n_items, self.n_ext,
                 {s: len(x.users) for s, x in self.split.items()})

    def emb_ext(self) -> np.ndarray:
        if self._emb is None:
            key = self.ctx.art(NS, "inputs", "emb_cold.npy")
            if self.ctx.store.exists(key):
                cold = v3.get_npy(self.ctx.store, key)
            else:
                from steam_rec.models.cb_emb import embed, item_text

                with phase("v4.embed_cold"):
                    cold, _ = embed(item_text(self.items.iloc[self.n_items:].reset_index(drop=True)))
                v3.put_npy(self.ctx.store, key, cold)
            self._emb = np.vstack([self.d3.item_emb(), cold]).astype(np.float32)
        return self._emb

    def x_tag_ext(self):
        """TF-IDF of tags ∪ genres over the extended item space (rows = item_idx)."""
        from steam_rec.models.cb_ext import tag_tfidf

        genres = self.items["genres"] if "genres" in self.items else [None] * self.n_ext
        return tag_tfidf([list(a if a is not None else []) + list(b if b is not None else [])
                          for a, b in zip(self.items["tags"], genres, strict=True)])

    def daily(self) -> pd.DataFrame:
        if getattr(self, "_daily", None) is None:
            self._daily = gc.read_parquet(self.ctx, self.ctx.art(NS, "inputs", "daily"))
        return self._daily

    def rel(self) -> np.ndarray:
        """Release proxy per extended item: day of its first positive review (all users)."""
        if getattr(self, "_rel", None) is None:
            self._rel = release_day(self.daily(), self.n_ext)
        return self._rel

    def hooks(self, model: str) -> dict:
        if model == "cb_ext":
            from steam_rec.models.cb_ext import item_matrix

            p = NEW["cb_ext"]
            return {"z": item_matrix(self.x_tag_ext(), self.emb_ext(), p["w_tag"], p["w_emb"])}
        if model == "cb_emb_ext":
            return {"x_tag": self.x_tag_ext(), "emb": self.emb_ext()}
        if model in ("two_tower", "two_tower_cold", "two_tower_cold_fx"):
            e = self.emb_ext()
            return {"emb": e[:self.n_items], "emb_cold": e[self.n_items:]}
        if model == "pop_recent_ext":
            return {"daily": self.daily(), "n_ext": self.n_ext}
        return self.d3.hooks(model)


_DATA: dict = {}


def _v4(ctx: Ctx) -> V4Data:
    if ctx.run_id not in _DATA:
        _DATA[ctx.run_id] = V4Data(ctx)
    return _DATA[ctx.run_id]


# ------------------------------------------------------------------ top-K with scores
def _topk(s, rows: np.ndarray, cols: np.ndarray, k: int, gcols: np.ndarray | None = None):
    """Masked (rows, cols) and global columns -> -inf; non-finite never returned. Returns (idx int32, score f32),
    -1 / -inf padded to k."""
    torch = gc.torch
    if torch is not None and isinstance(s, torch.Tensor):
        s = s.float().clone()
        if len(rows):
            s[torch.as_tensor(rows, device=s.device), torch.as_tensor(cols, device=s.device)] = -np.inf
        if gcols is not None and len(gcols):
            s[:, torch.as_tensor(gcols, device=s.device)] = -np.inf
        s = torch.nan_to_num(s, nan=-np.inf, posinf=-np.inf)
        v, i = torch.topk(s, min(k, s.shape[1]), dim=1)
        v, i = v.cpu().numpy(), i.int().cpu().numpy()
    else:
        s = np.array(s, np.float32, copy=True)
        if len(rows):
            s[rows, cols] = -np.inf
        if gcols is not None and len(gcols):
            s[:, gcols] = -np.inf
        s[~np.isfinite(s)] = -np.inf
        kk = min(k, s.shape[1])
        i = np.argpartition(-s, kk - 1, axis=1)[:, :kk]
        v = np.take_along_axis(s, i, axis=1)
        o = np.argsort(-v, axis=1, kind="stable")
        i, v = np.take_along_axis(i, o, axis=1).astype(np.int32), np.take_along_axis(v, o, axis=1)
    bad = ~np.isfinite(v)
    i[bad], v[bad] = -1, -np.inf
    if i.shape[1] < k:
        i = np.pad(i, ((0, 0), (0, k - i.shape[1])), constant_values=-1)
        v = np.pad(v, ((0, 0), (0, k - v.shape[1])), constant_values=-np.inf)
    return i, v.astype(np.float32)


def candidates(score_fn, sp: Split, n_items: int, unavail: np.ndarray, batch: int = 1024) -> dict:
    wi, ws, ci_, cs = [], [], [], []
    for s in range(0, len(sp.users), batch):
        u, ms = sp.users[s:s + batch], sp.masks[s:s + batch]
        sc = score_fn(u)
        rw = np.concatenate([np.full((m < n_items).sum(), j) for j, m in enumerate(ms)] or [np.zeros(0)]).astype(int)
        cw = np.concatenate([m[m < n_items] for m in ms] or [np.zeros(0)]).astype(int)
        a, b = _topk(sc[:, :n_items], rw, cw, LW)
        wi.append(a)
        ws.append(b)
        if sc.shape[1] > n_items:
            rc = np.concatenate([np.full((m >= n_items).sum(), j) for j, m in enumerate(ms)]).astype(int)
            cc = np.concatenate([m[m >= n_items] for m in ms]).astype(int) - n_items
            a, b = _topk(sc[:, n_items:], rc, cc, LC, unavail)
            ci_.append(np.where(a >= 0, a + n_items, -1).astype(np.int32))
            cs.append(b)
    out = {"w_items": np.concatenate(wi), "w_scores": np.concatenate(ws)}
    if ci_:
        out |= {"c_items": np.concatenate(ci_), "c_scores": np.concatenate(cs)}
    return out


def _cand_key(ctx: Ctx, model: str, proto: str, split: str) -> str:
    return ctx.art(NS, "cand", f"{model}_{proto}_{split}.npz")


def save_cand(ctx: Ctx, key: str, c: dict) -> None:
    p = gc.lake_path(ctx, key)
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp.npz")
    np.savez(tmp, **c)
    tmp.replace(p)


def load_cand(ctx: Ctx, key: str) -> dict:
    with np.load(gc.lake_path(ctx, key)) as z:
        return {k: z[k] for k in z.files}


# ------------------------------------------------------------------ v4-fit
def _params(ctx: Ctx, model: str) -> tuple[str, dict, int | None]:
    """(module name, params, fixed epoch count) — selected configs of v3, no grid.
    two_tower_cold: ID-dropout 0.5, early stopping on warm validation (v4.0; stopped at epoch 1).
    two_tower_cold_fx: ID-dropout 0.5, the v3 epoch count (fixed), so the content path trains as long as v3's."""
    if model in NEW:
        return ("cb_ext" if model == "cb_ext" else "pop_recent"), dict(NEW[model]), None
    base = {"two_tower_cold": "two_tower", "two_tower_cold_fx": "two_tower", "cb_emb_ext": "cb_emb"}.get(model, model)
    sel = ctx.get_json(ctx.art("v3", "selection", f"{base}.json"))
    params = dict(sel["params"])
    epochs = sel.get("extra", {}).get("epochs")
    if model == "two_tower_cold":
        return "two_tower", {**params, "id_dropout": 0.5}, None
    if model == "two_tower_cold_fx":
        return "two_tower", {**params, "id_dropout": 0.5}, int(epochs or params.get("max_epochs", 10))
    if model == "cb_emb_ext":
        return "cb_emb", params, None
    return base, params, epochs


def _save_weights(ctx: Ctx, model: str, proto: str, state: dict, meta: dict) -> dict:
    """torch state_dict -> v4/weights/<model>_<proto>.pt (lake, mirrored to Drive); returns size and SHA-256."""
    import hashlib

    torch = gc.torch
    p = gc.lake_path(ctx, ctx.art(NS, "weights", f"{model}_{proto}.pt"))
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    torch.save({"state_dict": state, **meta}, tmp)
    tmp.replace(p)
    return {"path": str(p.name), "bytes": p.stat().st_size, "sha256": hashlib.sha256(p.read_bytes()).hexdigest()}


def run_v4_fit(ctx: Ctx, model: str) -> dict:
    import importlib

    d = _v4(ctx)
    mod_name, params, epochs = _params(ctx, model)
    mod = importlib.import_module(f"steam_rec.models.{mod_name}")
    fit_fn = mod.fit_ext if model in ("pop_recent_ext", "cb_emb_ext") else mod.fit
    if DRY and epochs is not None:
        epochs = 1
    out: dict = {"params": params}
    for proto, fit_key, splits in (("A", "train", ("val", "test")), ("B", "trainval", ("test",))):
        info_key = ctx.art(NS, "fit", f"{model}_{proto}.json")
        if ctx.store.exists(info_key):
            out[proto] = ctx.get_json(info_key)
            epochs = out[proto].get("epochs", epochs)
            continue
        hooks = d.hooks(model)
        hooks["save_state"] = model in SAVE_STATE
        if epochs is not None:
            hooks["epochs"] = int(epochs)
        elif mod_name in ("two_tower", "sasrec") and DRY:
            hooks["epochs"] = 1
        elif mod_name in ("two_tower", "sasrec"):   # new torch variant: early stopping on validation (protocol A)
            val_sub = d.d3.eval["val"].subset(v3.VAL_SUBSET, seed=7)
            hooks["val_eval"] = lambda fn, vs=val_sub: gc.ndcg_quick(gc.recommend(fn, vs, K), vs.targets, K)
        t0 = time.time()
        with phase(f"v4.{model}.fit.{proto}"):
            score = fit_fn(d.d3.fit[fit_key], params, hooks)
        info = {"fit_s": round(time.time() - t0, 1)}
        if "epochs" in hooks.get("extra", {}):
            epochs = info["epochs"] = int(hooks["extra"]["epochs"])
        state = hooks.get("extra", {}).pop("state_dict", None)
        if state is not None:
            info["weights"] = _save_weights(ctx, model, proto, state, {"model": model, "params": params,
                                            "epochs": epochs, "n_items": d.n_items, "run_id": ctx.run_id})
            del state
        for split in splits:
            with phase(f"v4.{model}.cand.{proto}.{split}"):
                c = candidates(score, d.split[split], d.n_items, d.unavail[split])
            save_cand(ctx, _cand_key(ctx, model, proto, split), c)
            top = own_top(c)
            info[split] = {v: float(bs.per_user(top[r], t, K)[f"ndcg@{K}"].mean()) if len(r) else None
                           for v in ("warm", "full", "cold")
                           for r, t in [d.split[split].view(v)]}
            if "c_items" in c:   # warm view of the indexed list alone (what v3 measured)
                r, t = d.split[split].view("warm")
                info[split]["warm_indexed"] = float(bs.per_user(c["w_items"][r, :K], t, K)[f"ndcg@{K}"].mean())
        if model == "two_tower" and proto == "A" and ctx.store.exists(ctx.art("v3", "test", "two_tower.json")):
            # gate: id_dropout = 0 (+ content-only cold vectors appended) must leave the v3 model unchanged
            ref = ctx.get_json(ctx.art("v3", "test", "two_tower.json"))["A"][f"ndcg@{K}"]
            got = info["test"].get("warm_indexed", info["test"]["warm"])
            info["v3_gate"] = {"v3_A_warm": ref, "v4_A_warm": got, "ok": abs(got - ref) <= 0.002}
            if not info["v3_gate"]["ok"]:
                LOG.warning("v4 two_tower does not reproduce v3 test A: %s", info["v3_gate"])
        ctx.put_json(info_key, info)
        out[proto] = info
        LOG.info("v4 %s %s %s", model, proto, info)
        del score
        v3._free(ctx)
    return {p: out[p].get("test") for p in ("A", "B")}


# ------------------------------------------------------------------ hybrids (all on candidate arrays)
def own_top(c: dict, k: int = K) -> np.ndarray:
    """A model's own top-k over the extended space: indexed and cold lists merged by raw score."""
    if "c_items" not in c:
        w = c["w_items"][:, :k]
        return w if w.shape[1] == k else np.pad(w, ((0, 0), (0, k - w.shape[1])), constant_values=-1)
    return merge([(c["w_items"], c["w_scores"]), (c["c_items"], c["c_scores"])], k)


def merge(parts: list[tuple[np.ndarray, np.ndarray]], k: int = K) -> np.ndarray:
    """Disjoint item lists with comparable scores -> top-k by score (vectorised)."""
    items = np.concatenate([p[0] for p in parts], axis=1)
    sc = np.concatenate([np.where(p[0] >= 0, p[1], -np.inf) for p in parts], axis=1)
    o = np.argsort(-sc, axis=1, kind="stable")[:, :k]
    out = np.take_along_axis(items, o, axis=1)
    out[~np.isfinite(np.take_along_axis(sc, o, axis=1))] = -1
    if out.shape[1] < k:   # fewer candidates than k: pad, so every system has the same width
        out = np.pad(out, ((0, 0), (0, k - out.shape[1])), constant_values=-1)
    return out


def rank_score(items: np.ndarray, w: float, k0: float = 60.0) -> np.ndarray:
    r = np.arange(1, items.shape[1] + 1, dtype=np.float32)
    return np.where(items >= 0, w / (k0 + r), -np.inf).astype(np.float32)


def rrf(lists: list[tuple[np.ndarray, float]], k: int = K, k0: float = 60.0) -> np.ndarray:
    """Weighted reciprocal-rank fusion of possibly overlapping lists: score(i) = Σ_lists w / (k0 + rank).
    Ties: lower item id first. Vectorised (one np.unique over row·span + item)."""
    n = lists[0][0].shape[0]
    out = np.full((n, k), -1, np.int32)
    rows, items, sc = [], [], []
    for it, w in lists:
        if w == 0:
            continue
        it = np.asarray(it)
        ok = it >= 0
        rk = np.broadcast_to(np.arange(it.shape[1]), it.shape)
        rows.append(np.broadcast_to(np.arange(n)[:, None], it.shape)[ok])
        items.append(it[ok].astype(np.int64))
        sc.append((w / (k0 + rk + 1.0))[ok])
    if not rows or not sum(len(r) for r in rows):
        return out
    rows, items, sc = np.concatenate(rows), np.concatenate(items), np.concatenate(sc)
    span = int(items.max()) + 1
    uk, inv = np.unique(rows.astype(np.int64) * span + items, return_inverse=True)
    tot = np.bincount(inv.ravel(), weights=sc)
    ur, ui = uk // span, uk % span
    o = np.lexsort((ui, -tot, ur))
    ur, ui = ur[o], ui[o]
    pos = np.arange(len(ur)) - np.searchsorted(ur, ur, side="left")
    keep = pos < k
    out[ur[keep], pos[keep]] = ui[keep]
    return out


def slots(base: np.ndarray, cold: np.ndarray, m: int, k: int = K) -> np.ndarray:
    """Keep the last m positions for the top items of a (disjoint) side list; users without them keep the base."""
    if m == 0:
        return base[:, :k]
    return adaptive_slots(base, cold, np.full(len(base), m), k)


def adaptive_slots(base: np.ndarray, cold: np.ndarray, m_u: np.ndarray, k: int = K) -> np.ndarray:
    """H5: per-user number of slots m_u (last m_u positions <- side list, in its order; missing -> base)."""
    out = np.array(base[:, :k], copy=True)
    m_u = np.clip(np.asarray(m_u, np.int64), 0, min(k, cold.shape[1]))
    j = np.arange(k)[None, :]
    start = (k - m_u)[:, None]
    cv = np.take_along_axis(cold, np.clip(j - start, 0, cold.shape[1] - 1), axis=1)
    use = (j >= start) & (cv >= 0)
    out[use] = cv[use]
    return out


def blend(base: np.ndarray, cold: np.ndarray, beta: float, k: int = K) -> np.ndarray:
    """Single ranking: indexed item at rank r scores 1/(60+r), cold item at rank r scores beta/(60+r)."""
    return merge([(base[:, :k], rank_score(base[:, :k], 1.0)), (cold[:, :k], rank_score(cold[:, :k], beta))], k)


def release_day(daily: pd.DataFrame, n_ext: int) -> np.ndarray:
    """Day of the first positive review per extended item (release proxy); items without one: int32 max."""
    out = np.full(n_ext, np.iinfo(np.int32).max, np.int64)
    np.minimum.at(out, daily["item_idx"].to_numpy(np.int64), daily["day"].to_numpy(np.int64))
    return out


def new_hot_global(daily: pd.DataFrame, cutoff: int, window: int, rel: np.ndarray, top: int = 300) -> np.ndarray:
    """H6 source: items released within `window` days before the cut-off (index membership ignored), ranked by
    positives of the last NEW_HOT_DAYS days before the cut-off; only items with >= 1 recent positive."""
    from steam_rec.models.pop_recent import scores_ext

    s = scores_ext(daily, cutoff, NEW_HOT_DAYS, len(rel))
    ok = np.flatnonzero((rel >= cutoff - window) & (rel < cutoff) & (s >= 1.0))
    return ok[np.argsort(-s[ok], kind="stable")][:top]


def personal_list(glob: np.ndarray, masks: list[np.ndarray], base: np.ndarray, m: int = LC) -> np.ndarray:
    """Per user: the first m items of a global list that are neither in the user's history nor in the base top-K."""
    out = np.full((len(masks), m), -1, np.int32)
    g = glob.tolist()
    for i, mk in enumerate(masks):
        excl = set(mk.tolist())
        excl.update(base[i].tolist())
        j = 0
        for it in g:
            if it not in excl:
                out[i, j] = it
                j += 1
                if j == m:
                    break
    return out


def recent_share(masks: list[np.ndarray], rel: np.ndarray, cutoff: int, window: int = REL_WINDOW) -> np.ndarray:
    """H5: share of a user's history (everything reviewed before the cut-off) released within `window` days."""
    recent = (rel >= cutoff - window) & (rel < cutoff)
    return np.array([recent[mk].mean() if len(mk) else 0.0 for mk in masks], np.float64)


def _view_ndcg(top: np.ndarray, sp: Split, view: str) -> float:
    rows, tg = sp.view(view)
    return float(bs.per_user(top[rows], tg, K)[f"ndcg@{K}"].mean()) if len(rows) else 0.0


def base_list(c: dict, h) -> np.ndarray:
    """H1: weighted RRF of SASRec (1.0), EASE (w_ease) and Two-Tower (w_tt) indexed lists; plain SASRec if all 0."""
    if not isinstance(h, dict):
        h = {"w_ease": float(h)}
    lists = [(c[REF]["w_items"], 1.0)]
    for m, key in (("ease", "w_ease"), ("two_tower", "w_tt")):
        w = float(h.get(key) or 0.0)
        if w and m in c:
            lists.append((c[m]["w_items"], w))
    return c[REF]["w_items"][:, :K] if len(lists) == 1 else rrf(lists)


def model_sources(c: dict) -> dict[str, np.ndarray]:
    return {s: c[s]["c_items"] for s in COLD_SOURCES if s in c and "c_items" in c[s]}


def label(t: dict) -> str:
    fam = t["family"]
    if fam == "H1_rrf":
        return f"H1_rrf(sasrec+{t['w_ease']}·ease+{t['w_tt']}·tt)"
    if fam in (REF, "sasrec"):
        return fam
    if fam == "H4_single":
        return f"H4_single:{t['src']}"
    return f"{fam}:{t['src']}({t['param']})"


def apply_hybrid(cfg: dict, c: dict, base: np.ndarray, sources: dict | None = None,
                 r_u: np.ndarray | None = None) -> np.ndarray:
    fam = cfg["family"]
    if fam == REF or fam == "sasrec":
        return own_top(c[REF])
    if fam == "H1_rrf":
        return base_list(c, cfg)
    if fam == "H4_single":
        return own_top(c[cfg["src"]])
    side = (sources or model_sources(c))[cfg["src"]]
    if fam == "H2_slots":
        return slots(base, side, int(cfg["param"]))
    if fam == "H3_blend":
        return blend(base, side, float(cfg["param"]))
    if fam == "H5_adaptive":
        return adaptive_slots(base, side, np.rint(float(cfg["param"]) * r_u).astype(int))
    raise ValueError(fam)


def tune_hybrids(c: dict, sp: Split, extra_sources=None, r_u: np.ndarray | None = None) -> dict:
    """Validation (protocol A). c: model -> candidates; extra_sources(base) -> {name: side list} (H6 new_hot);
    r_u: per-user recent-release share (H5). Rule: max val full ndcg@K s.t. val warm >= WARM_FLOOR x SASRec.
    H1 weights are chosen by the same rule and become the base list of H2 / H3 / H5."""
    def score(top):
        return {v: _view_ndcg(top, sp, v) for v in ("warm", "full", "cold")}

    ref = {"family": REF, **score(own_top(c[REF]))}
    floor = WARM_FLOOR * ref["warm"]
    trials = [ref]
    h1_trials = []
    for we in (H1_EASE if "ease" in c else (0.0,)):
        for wt in (H1_TT if "two_tower" in c else (0.0,)):
            if we == 0 and wt == 0:
                continue
            t = {"family": "H1_rrf", "src": "", "param": f"{we}/{wt}", "w_ease": we, "w_tt": wt}
            t |= score(base_list(c, t))
            h1_trials.append(t)
    trials += h1_trials
    ok1 = [t for t in h1_trials if t["warm"] >= floor and t["full"] > ref["full"]]
    h1 = max(ok1, key=lambda t: t["full"]) if ok1 else {"w_ease": 0.0, "w_tt": 0.0}
    h1 = {"w_ease": h1["w_ease"], "w_tt": h1["w_tt"]}
    base = base_list(c, h1)
    sources = model_sources(c) | (extra_sources(base) if extra_sources else {})
    for src, side in sources.items():
        for m in H2_M:
            trials.append({"family": "H2_slots", "src": src, "param": m, **score(slots(base, side, m))})
        for b in H3_BETA:
            trials.append({"family": "H3_blend", "src": src, "param": b, **score(blend(base, side, b))})
        if r_u is not None:
            for mm in H5_MMAX:
                top = adaptive_slots(base, side, np.rint(mm * r_u).astype(int))
                trials.append({"family": "H5_adaptive", "src": src, "param": mm, **score(top)})
    for m in ("two_tower_cold", "two_tower_cold_fx"):
        if m in c:
            trials.append({"family": "H4_single", "src": m, "param": "", **score(own_top(c[m]))})
    ok = [t for t in trials if t["warm"] >= floor]
    chosen = max(ok, key=lambda t: t["full"]) if ok else ref
    best_per: dict = {}
    for t in ok:
        if t["family"] == REF:
            continue
        key = f"{t['family']}:{t.get('src', '')}"
        if key not in best_per or t["full"] > best_per[key]["full"]:
            best_per[key] = t
    return {"ref_warm": ref["warm"], "ref": ref, "h1": h1, "trials": trials, "best_per_family": best_per,
            "selected": chosen, "sources": sorted(sources),
            "rule": f"max val full ndcg@{K} s.t. val warm ndcg@{K} >= {WARM_FLOOR} x SASRec"}


# ------------------------------------------------------------------ v4-rescore (v3 top-K, no training)
def run_v4_rescore(ctx: Ctx) -> dict:
    """Gate + insurance: v3 protocol-A top-K of every GPU model rescored on the v3 users; warm must equal v3."""
    d = _v4(ctx)
    es = d.d3.eval["test"]
    sp = d.split["test"]
    pos = {int(u): i for i, u in enumerate(sp.users)}
    rows = np.array([pos.get(int(u), -1) for u in es.users])
    gate = {"v3_users": len(es.users), "missing_in_v4": int((rows < 0).sum())}
    same = [np.array_equal(np.sort(es.targets[j]), sp.t_warm[r]) for j, r in enumerate(rows) if r >= 0]
    gate["warm_targets_equal"] = float(np.mean(same)) if same else 0.0
    full_t = [np.concatenate([es.targets[j], sp.t_cold[r] if r >= 0 else np.zeros(0, np.int64)])
              for j, r in enumerate(rows)]
    cold_rows = [j for j, r in enumerate(rows) if r >= 0 and len(sp.t_cold[r])]
    w_all = bs.weights(len(es.users))
    out = {"gate": gate, "models": {}}
    for m in v3.GPU_MODELS:
        sel_key = ctx.art("v3", "selection", f"{m}.json")
        if not ctx.store.exists(sel_key):
            continue
        sel = ctx.get_json(sel_key)
        items = v3.get_npy(ctx.store, ctx.art("v3", "topk", f"{m}_{sel['key']}_testA.npy"))
        warm = bs.per_user(items, es.targets, K)
        full = bs.per_user(items, full_t, K)
        ref = ctx.get_json(ctx.art("v3", "test", f"{m}.json"))["A"]
        out["models"][m] = {
            "v3_A_ndcg": ref[f"ndcg@{K}"], "v3_A_recall": ref[f"recall@{K}"],
            "warm_ndcg": bs.ci(warm[f"ndcg@{K}"], w_all), "warm_recall": bs.ci(warm[f"recall@{K}"], w_all),
            "full_ndcg": bs.ci(full[f"ndcg@{K}"], w_all), "full_recall": bs.ci(full[f"recall@{K}"], w_all),
            "cold_ndcg_on_v3_users": float(bs.per_user(items[cold_rows], [sp.t_cold[rows[j]] for j in cold_rows],
                                                       K)[f"ndcg@{K}"].mean()) if cold_rows else None,
            "match_v3": abs(float(warm[f"ndcg@{K}"].mean()) - ref[f"ndcg@{K}"]) < 5e-6}
    out["gate"]["all_match_v3"] = all(v["match_v3"] for v in out["models"].values())
    out["gate"]["users_with_cold_targets"] = len(cold_rows)
    ctx.put_json(ctx.art(NS, "rescore.json"), out)
    LOG.info("v4 rescore gate: %s", out["gate"])
    if not DRY and not out["gate"]["all_match_v3"]:
        raise RuntimeError(f"v4 rescore does not reproduce v3 test A: {out['gate']}")
    return out["gate"]


# ------------------------------------------------------------------ v4-weights (SASRec refit B, weights kept)
def run_v4_weights(ctx: Ctx, model: str = "sasrec") -> dict:
    """Protocol-B refit with the epoch count of the v4 fit, state_dict saved to v4/weights/<model>_B.pt (serving).
    Test B is re-scored and compared with the v4 fit: GPU training is not bit-deterministic, so a difference
    > 0.002 ndcg is reported, not raised."""
    import importlib

    d = _v4(ctx)
    mod_name, params, epochs = _params(ctx, model)
    prev = ctx.get_json(ctx.art(NS, "fit", f"{model}_B.json"))
    epochs = 1 if DRY else int(prev.get("epochs") or epochs)
    hooks = d.hooks(model) | {"save_state": True, "epochs": epochs}
    with phase(f"v4.{model}.weights.B"):
        score = importlib.import_module(f"steam_rec.models.{mod_name}").fit(d.d3.fit["trainval"], params, hooks)
    state = hooks["extra"].pop("state_dict")
    info = {"epochs": epochs, "weights": _save_weights(ctx, model, "B", state, {
        "model": model, "params": params, "epochs": epochs, "n_items": d.n_items, "run_id": ctx.run_id})}
    del state
    c = candidates(score, d.split["test"], d.n_items, d.unavail["test"])
    top = own_top(c)
    info["test"] = {v: float(bs.per_user(top[r], t, K)[f"ndcg@{K}"].mean()) for v in ("warm", "full")
                    for r, t in [d.split["test"].view(v)]}
    info["fit_test"] = {v: prev["test"][v] for v in ("warm", "full")}
    info["max_abs_diff"] = max(abs(info["test"][v] - info["fit_test"][v]) for v in ("warm", "full"))
    info["reproduces_fit"] = info["max_abs_diff"] <= 0.002
    ctx.put_json(ctx.art(NS, "weights", f"{model}_B.json"), info)
    LOG.info("v4 weights %s: %s", model, info)
    del score
    v3._free(ctx)
    return info


# ------------------------------------------------------------------ v4-report
VIEWS = ["warm", "full", "cold", "cold_new", "cold_tail"]
KS = (10, 20)
V40 = {"family": "H1_rrf", "w_ease": 0.25, "w_tt": 0.0}      # selection of the v4.0 report (val warm rule)


def _cands(ctx: Ctx, proto: str, split: str) -> dict:
    return {m: load_cand(ctx, _cand_key(ctx, m, proto, split)) for m in CAND_MODELS
            if ctx.store.exists(_cand_key(ctx, m, proto, split))}


def _new_hot_sources(d: V4Data, sp: Split, cutoff: int):
    """H6 side lists (one per window D), personalised against the history and the given base list."""
    glob = {D: new_hot_global(d.daily(), cutoff, D, d.rel()) for D in NEW_HOT_D}
    return lambda base: {f"new_hot{D}": personal_list(g, sp.masks, base) for D, g in glob.items()}


def _systems(ctx: Ctx, d: V4Data, proto: str, split: str, tuned: dict, r_u: np.ndarray) -> dict[str, np.ndarray]:
    c = _cands(ctx, proto, split)
    systems = {m: own_top(x) for m, x in c.items()}
    if REF not in c:
        return systems
    cutoff = d.cut["val"] if proto == "A" else d.cut["test"]   # what the protocol's models may know
    base = base_list(c, tuned["h1"])
    sources = model_sources(c) | _new_hot_sources(d, d.split[split], cutoff)(base)
    for t in tuned["best_per_family"].values():
        if t["family"] == "H4_single" and t["src"] not in c:
            continue
        if t["family"] in ("H2_slots", "H3_blend", "H5_adaptive") and t["src"] not in sources:
            continue
        systems[label(t)] = apply_hybrid(t, c, base, sources, r_u)
    if "ease" in c:
        systems["★ v4.0 = H1(sasrec+0.25·ease)"] = base_list(c, V40)
    sel = tuned["selected"]
    if sel["family"] in ("H2_slots", "H3_blend", "H5_adaptive") and sel["src"] not in sources:
        return systems
    if sel["family"] == "H4_single" and sel["src"] not in c:
        return systems
    systems[f"★ v4.1 = {label(sel)}"] = apply_hybrid(sel, c, base, sources, r_u)
    return systems


def _diag(d: V4Data) -> dict:
    """How much of each split's targets are new releases (first positive within 90 days before the cut-off)."""
    rel = d.rel()
    out = {}
    for s, sp in d.split.items():
        cut = d.cut[s]
        recent = (rel >= cut - 90) & (rel < cut)
        rows, tg = sp.view("full")
        n_t = sum(len(t) for t in tg)
        hit = [recent[t].sum() for t in tg]
        out[s] = {"users": len(rows), "targets": int(n_t), "new_release_targets": int(sum(hit)),
                  "new_release_target_share": round(float(sum(hit) / max(1, n_t)), 4),
                  "users_with_new_release_target": int(sum(h > 0 for h in hit)),
                  "new_release_in_index": int(recent[:d.n_items].sum()),
                  "new_release_cold": int(recent[d.n_items:].sum())}
    return out


def run_v4_report(ctx: Ctx) -> dict:
    d = _v4(ctx)
    cv = _cands(ctx, "A", "val")
    if REF not in cv:
        raise RuntimeError("v4-report needs the sasrec candidates")
    rel = d.rel()
    r_u = {s: recent_share(sp.masks, rel, d.cut[s]) for s, sp in d.split.items()}
    with phase("v4.tune_hybrids"):
        tuned = tune_hybrids(cv, d.split["val"], _new_hot_sources(d, d.split["val"], d.cut["val"]), r_u["val"])
    ctx.put_json(ctx.art(NS, "hybrid_val.json"), tuned)
    sp = d.split["test"]
    views = {v: sp.view(v, d.new) for v in VIEWS}
    w = {v: bs.weights(len(r), seed=i) for i, (v, (r, _)) in enumerate(views.items())}
    res: dict = {"meta": d.meta, "diag": _diag(d),
                 "hybrid_val": {k: tuned[k] for k in ("h1", "selected", "rule", "ref_warm", "ref", "sources")}}
    mets = [f"{m}@{k}" for k in KS for m in ("ndcg", "recall")]
    for proto in ("A", "B"):
        with phase(f"v4.report.{proto}"):
            systems = _systems(ctx, d, proto, "test", tuned, r_u["test"])
            per = {name: {v: bs.per_user_multi(top[r], t, KS) for v, (r, t) in views.items()}
                   for name, top in systems.items()}
            res[proto] = {}
            for name, top in systems.items():
                row = {}
                for v in VIEWS:
                    for met in mets:
                        row[f"{v}_{met}"] = bs.ci(per[name][v][met], w[v])
                        if name != REF and REF in per and v in ("warm", "full", "cold"):
                            row[f"{v}_{met}_vs_{REF}"] = bs.paired(per[name][v][met], per[REF][v][met], w[v])
                rows, _ = views["full"]
                t = top[rows]
                row["cold_exposure"] = round(float((t >= d.n_items).sum() / max(1, (t >= 0).sum())), 4)
                row["catalog_coverage"] = round(len(np.unique(t[t >= 0])) / d.n_ext, 4)
                res[proto][name] = row
    ctx.put_json(ctx.art(NS, "report", "metrics.json"), res)
    md = render(ctx, res, tuned)
    ctx.store.put_text(ctx.art(NS, "report", "benchmark_v4.md"), md)
    print(md)
    return {"selected": tuned["selected"], "systems": list(res["A"])}


# ------------------------------------------------------------------ v4-stream (top-K of the v4.1 systems for Kafka)
# Protocol B, test split, the 100k users of the `full` view (hash sample of users with a positive test review):
# the snapshot a deployed system would serve on t_test. Rebuilt from the stored candidates (no fit), so the offline
# ndcg of every exported list must equal the v4 report exactly (STREAM_GATE).
NEW_HOT_SLOT = {"family": "H2_slots", "src": f"new_hot{NEW_HOT_DAYS}", "param": 1}
STREAM_V4 = {
    "sasrec": "SASRec, own top-20 (indexed items only)",
    "ease": "EASE, own top-20 (indexed items only)",
    "pop_recent_ext": f"positives of the last {NEW['pop_recent_ext']['days']} days over the extended item space "
                      "(cold games included)",
    "h1": "H1 = weighted RRF of SASRec (1.0) + EASE (0.25): v4.1 default",
    "h1_new_hot": f"H1 with its last slot given to the top new release (first positive <= {NEW_HOT_DAYS} days "
                  f"before t_test) ranked by positives of the last {NEW_HOT_DAYS} days, not in the history or "
                  "in H1: option C (behind a flag)",
}
STREAM_GATE = {"sasrec": REF, "ease": "ease", "pop_recent_ext": "pop_recent_ext",
               "h1": "★ v4.0 = H1(sasrec+0.25·ease)", "h1_new_hot": label(NEW_HOT_SLOT)}
STREAM_TOL = 1e-5


def stream_systems(c: dict, new_hot_side) -> dict[str, np.ndarray]:
    """{model: [n_users, K] item_idx} for STREAM_V4; new_hot_side(base) -> {NEW_HOT_SLOT["src"]: side list}."""
    base = base_list(c, V40)
    out = {m: own_top(c[m]) for m in ("sasrec", "ease", "pop_recent_ext")}
    out["h1"] = base
    out["h1_new_hot"] = apply_hybrid(NEW_HOT_SLOT, c, base, new_hot_side(base))
    return out


def stream_gate(tops: dict[str, np.ndarray], sp: Split, ref: dict) -> dict:
    """Offline ndcg@K (warm, full) of each exported list vs the v4 report (protocol B, test)."""
    out = {}
    for m, top in tops.items():
        got = {v: round(_view_ndcg(top, sp, v), 6) for v in ("warm", "full")}
        want = {v: ref[STREAM_GATE[m]][f"{v}_ndcg@{K}"]["mean"] for v in ("warm", "full")}
        out[m] = {"ndcg": got, "report": want, "ok": all(abs(got[v] - want[v]) <= STREAM_TOL for v in got)}
    return out


def run_v4_stream(ctx: Ctx) -> dict:
    """artifacts/<run>/stream_v4/: topk_stream.parquet, catalog.parquet, stream_manifest.json (published to HF)."""
    from pyspark.sql import functions as F

    d = _v4(ctx)
    sp = d.split["test"]
    c = _cands(ctx, "B", "test")
    miss = [m for m in ("sasrec", "ease", "pop_recent_ext") if m not in c]
    if miss:
        raise RuntimeError(f"v4-stream needs the protocol-B test candidates of {miss}")
    glob = new_hot_global(d.daily(), d.cut["test"], NEW_HOT_DAYS, d.rel())
    with phase("v4.stream.systems"):
        tops = stream_systems(c, lambda base: {NEW_HOT_SLOT["src"]: personal_list(glob, sp.masks, base)})
    gate = stream_gate(tops, sp, ctx.get_json(ctx.art(NS, "report", "metrics.json"))["B"])
    LOG.info("v4 stream gate: %s", gate)
    if not DRY and not all(g["ok"] for g in gate.values()):
        raise RuntimeError(f"v4-stream lists do not reproduce the v4 report: {gate}")
    rows = np.flatnonzero(sp.flags["full"])
    users = sp.users[rows]
    umap = ctx.read(ctx.gold("id_map_users")).select("user_idx", "user_id").toPandas()
    user_ids = umap.set_index("user_idx")["user_id"]
    app_ids = d.items.set_index("item_idx")["app_id"]   # extended space: cold games map to their app_id too
    frames, models = [], {}
    for m, top in tops.items():
        df = v3._topk_frame(users, top[rows], user_ids, app_ids, m)
        models[m] = {"description": STREAM_V4[m], "offline_test_B": gate[m]["ndcg"], "rows": len(df),
                     "users": int(df["user_id"].nunique()),
                     "cold_share": round(float((top[rows] >= d.n_items).sum() / max(1, (top[rows] >= 0).sum())), 4)}
        frames.append(df)
    cat = (ctx.read(ctx.silver("game_catalog"))
           .join(ctx.read(ctx.art(NS, "inputs", "items")).select("app_id", "cold"), "app_id")
           .select("app_id", "title", "rating", "positive_ratio", "price_final", "tags", (~F.col("cold")).alias("indexed"))
           .toPandas())   # indexed = in the CF index; the others are cold games (scored by content / popularity only)
    t_test = ctx.cfg.split.t_test
    protocol = (f"B: fit on train+val (< {t_test}), mask = items reviewed before {t_test}, top-{K} over the extended "
                f"item space (cold games available before {t_test} included) for the {len(users)} users of the "
                "v4 full view (test)")
    extra = {"version": "v4.1", "n_indexed_items": d.n_items, "n_ext_items": d.n_ext,
             "source": f"artifacts/<run>/{NS}/cand/<model>_B_test.npz + reports/benchmark_v4.md"}
    return v3.write_stream_bundle(ctx, ("stream_v4",), frames, cat, protocol, models, extra) | {
        "gate": {m: g["ok"] for m, g in gate.items()}}


def _d(r: dict | None) -> str:
    return f"{r['diff']:+.4f} [{r['lo']:+.4f}, {r['hi']:+.4f}]" if r else "—"


def render(ctx: Ctx, res: dict, tuned: dict) -> str:
    m = res["meta"]
    nd = f"ndcg@{K}"
    out = [f"# Benchmark v4 — warm-only / full / cold-only (run `{ctx.run_id}`)", "",
           (f"Indexed items {m['n_items']:,}; cold catalog items available before test {m['n_ext'] - m['n_items']:,}. "
           f"Test users: warm {m['test_warm_users']:,} (= v3 eval users), full {m['test_full_users']:,}, "
           f"cold {m['test_cold_users']:,}. Test targets warm {m['test_warm_targets']:,}, cold "
           f"{m['test_cold_targets']:,}; dropped (released after the cut-off) {m['test_dropped_unavailable']:,}."),
           "", ("Values: mean [95% bootstrap CI], 1000 Poisson replicates over users. Δ = paired difference vs SASRec "
                "(same replicates). Coverage = distinct items in the top-20 of the full view / extended catalog."),
           "", ("v4.1 additions (designed after the v4.0 test results, selected on validation only): Two-Tower in "
                "H1, H1 chosen by val full, H3 β > 1, H4 single models, H5 adaptive slots, H6 `new_hot` (new "
                "releases by first-review date, index membership ignored), `cb_emb_ext`, `two_tower`, "
                "`two_tower_cold_fx`."), ""]
    for proto, title in (("A", "Protocol A — fit on train"), ("B", "Protocol B — refit on train+val")):
        out += [f"## {title}", "",
                (f"| System | warm {nd} | full {nd} | cold {nd} | cold-new {nd} | cold-tail {nd} | full recall@{K} "
                 f"| full ndcg@10 | Δ warm {nd} | Δ full {nd} | cold exp. | coverage |"),
                "|---|---|---|---|---|---|---|---|---|---|---|---|"]
        for name, r in res[proto].items():
            out.append(f"| {name} | " + " | ".join(bs.fmt(r[f"{v}_{nd}"]) for v in VIEWS)
                       + f" | {bs.fmt(r[f'full_recall@{K}'])} | {bs.fmt(r['full_ndcg@10'])}"
                       + f" | {_d(r.get(f'warm_{nd}_vs_{REF}'))} | {_d(r.get(f'full_{nd}_vs_{REF}'))}"
                       + f" | {r['cold_exposure']:.3f} | {r['catalog_coverage']:.3f} |")
        out.append("")
    dg = res.get("diag", {})
    if dg:
        out += ["## New releases in the targets (first positive review ≤ 90 days before the cut-off)", "",
                ("| split | users | targets | new-release targets | share | users with one | new releases in index "
                 "| new releases cold |"), "|---|---|---|---|---|---|---|---|"]
        for s, x in dg.items():
            out.append(f"| {s} | {x['users']:,} | {x['targets']:,} | {x['new_release_targets']:,} | "
                       f"{x['new_release_target_share']:.3f} | {x['users_with_new_release_target']:,} | "
                       f"{x['new_release_in_index']:,} | {x['new_release_cold']:,} |")
        out.append("")
    sel = tuned["selected"]
    out += ["## Hybrid selection on validation (protocol A)", "",
            (f"Rule: {tuned['rule']}. SASRec val warm {nd} = {tuned['ref_warm']:.4f} (full "
             f"{tuned['ref']['full']:.4f}). H1 base: EASE {tuned['h1']['w_ease']}, Two-Tower {tuned['h1']['w_tt']}."),
            "", (f"**v4.1 selected: `{label(sel)}`** — val warm {sel['warm']:.4f}, full {sel['full']:.4f}, "
                 f"cold {sel['cold']:.4f}. v4.0 selection was H1(sasrec+0.25·ease) by the val warm rule."), "",
            "Best configuration per family and source (passing the warm floor):", "",
            "| family | source | param | val warm | val full | val cold |", "|---|---|---|---|---|---|"]
    for t in sorted(tuned["best_per_family"].values(), key=lambda t: -t["full"]):
        out.append(f"| {t['family']} | {t.get('src', '')} | {t.get('param', '')} | {t['warm']:.4f} | "
                   f"{t['full']:.4f} | {t['cold']:.4f} |")
    out += ["", f"All {len(tuned['trials'])} validation trials: `hybrid_val.json`."]
    return "\n".join(out) + "\n"
