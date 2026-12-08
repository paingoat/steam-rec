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
COLD_SOURCES = ["cb_ext", "two_tower_cold", "pop_recent_ext"]
V4_MODELS = ["sasrec", "ease", "cb_ext", "two_tower_cold", "pop_recent_ext", "pop_recent", "ials"]
NEW = {"cb_ext": {"w_tag": 1.0, "w_emb": 0.5}, "pop_recent_ext": {"days": 30}}
REF = "sasrec"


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

    def hooks(self, model: str) -> dict:
        if model == "cb_ext":
            from steam_rec.models.cb_ext import item_matrix, tag_tfidf

            tags = [list(a if a is not None else []) + list(b if b is not None else [])
                    for a, b in zip(self.items["tags"], self.items.get("genres", [None] * self.n_ext), strict=True)]
            p = NEW["cb_ext"]
            return {"z": item_matrix(tag_tfidf(tags), self.emb_ext(), p["w_tag"], p["w_emb"])}
        if model == "two_tower_cold":
            e = self.emb_ext()
            return {"emb": e[:self.n_items], "emb_cold": e[self.n_items:]}
        if model == "pop_recent_ext":
            return {"daily": gc.read_parquet(self.ctx, self.ctx.art(NS, "inputs", "daily")), "n_ext": self.n_ext}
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
    """(module name, params, fixed epoch count) — selected configs of v3, no grid."""
    if model in NEW:
        return ("cb_ext" if model == "cb_ext" else "pop_recent"), dict(NEW[model]), None
    base = "two_tower" if model == "two_tower_cold" else model
    sel = ctx.get_json(ctx.art("v3", "selection", f"{base}.json"))
    params = dict(sel["params"])
    if model == "two_tower_cold":
        return "two_tower", {**params, "id_dropout": 0.5}, None
    return base, params, sel.get("extra", {}).get("epochs")


def run_v4_fit(ctx: Ctx, model: str) -> dict:
    import importlib

    d = _v4(ctx)
    mod_name, params, epochs = _params(ctx, model)
    mod = importlib.import_module(f"steam_rec.models.{mod_name}")
    fit_fn = mod.fit_ext if model == "pop_recent_ext" else mod.fit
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
        for split in splits:
            with phase(f"v4.{model}.cand.{proto}.{split}"):
                c = candidates(score, d.split[split], d.n_items, d.unavail[split])
            save_cand(ctx, _cand_key(ctx, model, proto, split), c)
            top = own_top(c)
            info[split] = {v: float(bs.per_user(top[r], t, K)[f"ndcg@{K}"].mean()) if len(r) else None
                           for v in ("warm", "full", "cold")
                           for r, t in [d.split[split].view(v)]}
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
        return c["w_items"][:, :k]
    return merge([(c["w_items"], c["w_scores"]), (c["c_items"], c["c_scores"])], k)


def merge(parts: list[tuple[np.ndarray, np.ndarray]], k: int = K) -> np.ndarray:
    """Disjoint item lists with comparable scores -> top-k by score (vectorised)."""
    items = np.concatenate([p[0] for p in parts], axis=1)
    sc = np.concatenate([np.where(p[0] >= 0, p[1], -np.inf) for p in parts], axis=1)
    o = np.argsort(-sc, axis=1, kind="stable")[:, :k]
    out = np.take_along_axis(items, o, axis=1)
    out[~np.isfinite(np.take_along_axis(sc, o, axis=1))] = -1
    return out


def rank_score(items: np.ndarray, w: float, k0: float = 60.0) -> np.ndarray:
    r = np.arange(1, items.shape[1] + 1, dtype=np.float32)
    return np.where(items >= 0, w / (k0 + r), -np.inf).astype(np.float32)


def rrf(lists: list[tuple[np.ndarray, float]], k: int = K, k0: float = 60.0) -> np.ndarray:
    """Weighted reciprocal-rank fusion of possibly overlapping lists."""
    n = lists[0][0].shape[0]
    out = np.full((n, k), -1, np.int32)
    for i in range(n):
        acc: dict[int, float] = {}
        for items, w in lists:
            if w == 0:
                continue
            for r, it in enumerate(items[i].tolist()):
                if it >= 0:
                    acc[it] = acc.get(it, 0.0) + w / (k0 + r + 1)
        best = sorted(acc.items(), key=lambda x: (-x[1], x[0]))[:k]
        out[i, :len(best)] = [b[0] for b in best]
    return out


def slots(base: np.ndarray, cold: np.ndarray, m: int, k: int = K) -> np.ndarray:
    """Keep the last m positions for the top cold items (disjoint from the indexed base list)."""
    if m == 0:
        return base[:, :k]
    head = base[:, :k - m]
    tail = cold[:, :m]
    out = np.concatenate([head, tail], axis=1)
    # users without cold candidates: refill from the base list
    miss = tail < 0
    if miss.any():
        fill = base[:, k - m:k]
        out[:, k - m:] = np.where(miss, fill, tail)
    return out


def blend(base: np.ndarray, cold: np.ndarray, beta: float, k: int = K) -> np.ndarray:
    """Single ranking: indexed item at rank r scores 1/(60+r), cold item at rank r scores beta/(60+r)."""
    return merge([(base[:, :k], rank_score(base[:, :k], 1.0)), (cold[:, :k], rank_score(cold[:, :k], beta))], k)


def _view_ndcg(top: np.ndarray, sp: Split, view: str) -> float:
    rows, tg = sp.view(view)
    return float(bs.per_user(top[rows], tg, K)[f"ndcg@{K}"].mean()) if len(rows) else 0.0


def tune_hybrids(c: dict, sp: Split) -> dict:
    """Validation (protocol A). c: model -> candidates. Returns the chosen config per family and the selection."""
    ref = own_top(c[REF])
    ref_warm = _view_ndcg(ref, sp, "warm")
    trials = []
    h1 = {"w_ease": 0.0, "warm": ref_warm}
    if "ease" in c:
        for w in (0.25, 0.5, 1.0):
            top = rrf([(c[REF]["w_items"], 1.0), (c["ease"]["w_items"], w)])
            sc = _view_ndcg(top, sp, "warm")
            trials.append({"family": "H1_rrf", "w_ease": w, "warm": sc})
            if sc > h1["warm"]:
                h1 = {"w_ease": w, "warm": sc}
    base = base_list(c, h1["w_ease"])
    for src in [s for s in COLD_SOURCES if s in c and "c_items" in c[s]]:
        for fam, grid in (("H2_slots", (1, 2, 3, 4, 6)), ("H3_blend", (0.1, 0.2, 0.35, 0.5, 0.75, 1.0))):
            for g in grid:
                top = slots(base, c[src]["c_items"], g) if fam == "H2_slots" else blend(base, c[src]["c_items"], g)
                trials.append({"family": fam, "src": src, "param": g, "warm": _view_ndcg(top, sp, "warm"),
                               "full": _view_ndcg(top, sp, "full"), "cold": _view_ndcg(top, sp, "cold")})
    base_full = _view_ndcg(base, sp, "full")
    ok = [t for t in trials if "full" in t and t["warm"] >= 0.98 * ref_warm]
    chosen = max(ok, key=lambda t: t["full"]) if ok else None
    if chosen is None or chosen["full"] <= base_full:
        chosen = {"family": "H1_rrf" if h1["w_ease"] else REF, "full": base_full, "warm": h1["warm"]}
    best_per = {}
    for t in trials:
        if "full" not in t:
            continue
        key = f"{t['family']}:{t['src']}"
        if t["warm"] >= 0.98 * ref_warm and (key not in best_per or t["full"] > best_per[key]["full"]):
            best_per[key] = t
    return {"ref_warm": ref_warm, "h1": h1, "trials": trials, "best_per_family": best_per, "selected": chosen,
            "base_full": base_full, "rule": "max val full ndcg@20 s.t. val warm ndcg@20 >= 0.98 x SASRec"}


def base_list(c: dict, h1w: float) -> np.ndarray:
    return c[REF]["w_items"][:, :K] if h1w == 0 else rrf([(c[REF]["w_items"], 1.0), (c["ease"]["w_items"], h1w)])


def apply_hybrid(cfg: dict, c: dict, base: np.ndarray) -> np.ndarray:
    fam = cfg["family"]
    if fam in (REF, "H1_rrf"):
        return base[:, :K]
    cold = c[cfg["src"]]["c_items"]
    return slots(base, cold, int(cfg["param"])) if fam == "H2_slots" else blend(base, cold, float(cfg["param"]))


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


# ------------------------------------------------------------------ v4-report
VIEWS = ["warm", "full", "cold", "cold_new", "cold_tail"]


def _systems(ctx: Ctx, proto: str, split: str, tuned: dict | None) -> dict[str, np.ndarray]:
    c = {m: load_cand(ctx, _cand_key(ctx, m, proto, split)) for m in V4_MODELS
         if ctx.store.exists(_cand_key(ctx, m, proto, split))}
    systems = {m: own_top(x) for m, x in c.items()}
    if tuned is None or REF not in c:
        return systems
    h1w = tuned["h1"]["w_ease"] if "ease" in c else 0.0
    base = base_list(c, h1w)
    if h1w:
        systems[f"H1_rrf(sasrec+{h1w}·ease)"] = base
    for key, t in tuned["best_per_family"].items():
        if t["src"] in c:
            systems[f"{key}({t['param']})"] = apply_hybrid(t, c, base)
    sel = tuned["selected"]
    if sel["family"] in ("H2_slots", "H3_blend") and sel["src"] not in c:
        return systems
    systems["★ production"] = apply_hybrid(sel, c, base)
    return systems


def run_v4_report(ctx: Ctx) -> dict:
    d = _v4(ctx)
    cv = {m: load_cand(ctx, _cand_key(ctx, m, "A", "val")) for m in V4_MODELS
          if ctx.store.exists(_cand_key(ctx, m, "A", "val"))}
    if REF not in cv:
        raise RuntimeError("v4-report needs the sasrec candidates")
    with phase("v4.tune_hybrids"):
        tuned = tune_hybrids(cv, d.split["val"])
    ctx.put_json(ctx.art(NS, "hybrid_val.json"), tuned)
    sp = d.split["test"]
    views = {v: sp.view(v, d.new) for v in VIEWS}
    w = {v: bs.weights(len(r), seed=i) for i, (v, (r, _)) in enumerate(views.items())}
    res: dict = {"meta": d.meta, "hybrid_val": {k: tuned[k] for k in ("h1", "selected", "rule", "ref_warm")}}
    for proto in ("A", "B"):
        systems = _systems(ctx, proto, "test", tuned)
        per = {}
        for name, top in systems.items():
            per[name] = {v: bs.per_user(top[r], t, K) for v, (r, t) in views.items()}
        res[proto] = {}
        for name, top in systems.items():
            row = {}
            for v in VIEWS:
                for met in (f"ndcg@{K}", f"recall@{K}"):
                    row[f"{v}_{met}"] = bs.ci(per[name][v][met], w[v])
                    if name != REF and REF in per:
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


def render(ctx: Ctx, res: dict, tuned: dict) -> str:
    m = res["meta"]
    nd = f"ndcg@{K}"
    out = [f"# Benchmark v4 — warm-only / full / cold-only (run `{ctx.run_id}`)", "",
           (f"Indexed items {m['n_items']:,}; cold catalog items available before test {m['n_ext'] - m['n_items']:,}. "
           f"Test users: warm {m['test_warm_users']:,} (= v3 eval users), full {m['test_full_users']:,}, "
           f"cold {m['test_cold_users']:,}. Test targets warm {m['test_warm_targets']:,}, cold "
           f"{m['test_cold_targets']:,}; dropped (released after the cut-off) {m['test_dropped_unavailable']:,}."),
           "", "Values: mean [95% bootstrap CI], 1000 Poisson replicates over users. Δ = paired difference vs SASRec.",
           ""]
    for proto, title in (("A", "Protocol A — fit on train"), ("B", "Protocol B — refit on train+val")):
        out += [f"## {title}", "",
                (f"| System | warm {nd} | full {nd} | cold {nd} | cold-new {nd} | cold-tail {nd} | full recall@{K} "
                f"| Δ full {nd} vs SASRec | cold exposure |"), "|---|---|---|---|---|---|---|---|---|"]
        for name, r in res[proto].items():
            dlt = r.get(f"full_{nd}_vs_{REF}")
            ds = f"{dlt['diff']:+.4f} [{dlt['lo']:+.4f}, {dlt['hi']:+.4f}]" if dlt else "—"
            out.append(f"| {name} | " + " | ".join(bs.fmt(r[f"{v}_{nd}"]) for v in VIEWS)
                       + f" | {bs.fmt(r[f'full_recall@{K}'])} | {ds} | {r['cold_exposure']:.3f} |")
        out.append("")
    out += ["## Hybrid selection on validation (protocol A)", "", (f"Rule: {tuned['rule']}. SASRec val warm "
            f"{nd} = {tuned['ref_warm']:.4f}; H1 weight of EASE = {tuned['h1']['w_ease']}."), "",
            f"Selected: `{tuned['selected']}`", "", "| family | source | param | val warm | val full | val cold |",
            "|---|---|---|---|---|---|"]
    for t in tuned["trials"]:
        out.append(f"| {t['family']} | {t.get('src', '')} | {t.get('param', t.get('w_ease'))} | {t['warm']:.4f} | "
                   f"{t.get('full', float('nan')):.4f} | {t.get('cold', float('nan')):.4f} |")
    return "\n".join(out) + "\n"
