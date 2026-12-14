"""v4-serving: the unified serving bundle v4.1, read by the web demo, the CLI demo and the Kafka stream job.

One snapshot (protocol B: fit on train+val, frozen at t_test), one user set (the 100k users of the v4 full view),
one extended catalog, one registry of systems. Every list is rebuilt from the stored protocol-B test candidates
(no fit), and its offline ndcg@K (warm, full, cold) must equal the v4 report (metrics.json, B) to SERVING_TOL.

artifacts/<run>/serving_v41/
  manifest.json          version, run_id, protocol, cutoff, users, K, models{...}, files{sha256, bytes}
  users.parquet          user_id int64, sorted: the user set (row order of the dense matrices the loader builds)
  topk/<model>.parquet   user_id, app_id, rank, model (one file per model, loaded lazily by the serving layer)
  catalog.parquet        extended catalog: app_id, item_idx, title, rating, positive_ratio, price_final, tags,
                         genres, indexed, avail
  cb_x_tag.npz           TF-IDF of tag tokens over the extended catalog (rows = item_idx), L2-normalised
  cb_tag_idf.npy, cb_tag_vocab.json
  popularity.parquet     app_id, pop_all (positives before t_test), pop_30d (last 30 days before t_test)

Adding a system = one entry in SERVING_V41 (+ its candidates); the web and the stream job read the manifest."""

from __future__ import annotations

import json
import re

import numpy as np
import pandas as pd

from steam_rec.common.logging import LOG, phase
from steam_rec.pipelines import eval_v4 as v4
from steam_rec.pipelines import modeling_v3 as v3
from steam_rec.pipelines.runner import Ctx

VERSION = "v4.1"
OUT = "serving_v41"
SERVING_TOL = 1e-5
VIEWS = ("warm", "full", "cold")

# name -> label, group, description, build (own:<cand model> | h1 | h1_new_hot), gate (metrics.json B row)
_OWN = lambda m: {"build": f"own:{m}", "gate": m}
SERVING_V41: dict[str, dict] = {
    "h1": {"label": "H1 · SASRec + EASE", "group": "hybrid", "default": True, "build": "h1",
           "gate": "★ v4.0 = H1(sasrec+0.25·ease)",
           "description": "Weighted reciprocal-rank fusion of the SASRec (1.0) and EASE (0.25) lists. "
                          "Chosen on validation: the v4.1 default."},
    "h1_new_hot": {"label": "H1 + new-hot slot", "group": "hybrid", "build": "h1_new_hot",
                   "gate": v4.label(v4.NEW_HOT_SLOT),
                   "description": f"H1 with its last slot given to the most reviewed new release of the last "
                                  f"{v4.NEW_HOT_DAYS} days that the user has not seen (option C, behind a flag)."},
    "sasrec": {"label": "SASRec", "group": "collaborative", **_OWN("sasrec"),
               "description": "Self-attentive sequential model over the user's ordered positive reviews. "
                              "Best single model."},
    "ease": {"label": "EASE", "group": "collaborative", **_OWN("ease"),
             "description": "Closed-form item-item linear autoencoder on the user x game matrix (lambda = 300)."},
    "ials": {"label": "iALS", "group": "collaborative", **_OWN("ials"),
             "description": "Implicit alternating least squares (GPU, implicit library), playtime confidence."},
    "two_tower": {"label": "Two-Tower", "group": "collaborative", **_OWN("two_tower"),
                  "description": "User and item towers (ID + MiniLM text), sampled softmax; also scores new games."},
    "cb_ext": {"label": "Content: tags + text", "group": "content", **_OWN("cb_ext"),
               "description": "User profile = weighted sum of TF-IDF tags and MiniLM text of the games played; "
                              "scores new games from content alone."},
    "cb_emb_ext": {"label": "Content: MiniLM kNN", "group": "content", **_OWN("cb_emb_ext"),
                   "description": "Item kNN on MiniLM text embeddings + tags over the extended catalog."},
    "two_tower_cold_fx": {"label": "Two-Tower (cold, fixed epochs)", "group": "content",
                          **_OWN("two_tower_cold_fx"),
                          "description": "Two-Tower with ID dropout 0.5 so the content path also serves new games."},
    "two_tower_cold": {"label": "Two-Tower (cold, early stop)", "group": "content", **_OWN("two_tower_cold"),
                       "description": "Two-Tower with ID dropout 0.5, early stopping on warm validation."},
    "pop_recent_ext": {"label": "Popular 30 days", "group": "popularity", **_OWN("pop_recent_ext"),
                       "description": "Positive reviews of the last 30 days over the extended catalog "
                                      "(new games included)."},
    "pop_recent": {"label": "Popular 30 days (indexed)", "group": "popularity", **_OWN("pop_recent"),
                   "description": "Positive reviews of the last 30 days, games of the CF index only."},
    "als_spark": {"label": "ALS (Spark, legacy)", "group": "legacy", **_OWN("als_spark"),
                  "description": "Spark MLlib implicit ALS (v2 baseline), refit on train+val. No new games."},
    "cb_tfidf": {"label": "CB TF-IDF (Spark, legacy)", "group": "legacy", **_OWN("cb_tfidf"),
                 "description": "v2 content baseline: item kNN on TF-IDF tags + description. No new games."},
    "popularity_all": {"label": "Popularity all-time (legacy)", "group": "legacy", **_OWN("popularity_all"),
                       "description": "v2 baseline: positive reviews of all time before the cut-off."},
}
GROUP_ORDER = ["hybrid", "collaborative", "content", "popularity", "legacy"]


def build_systems(c: dict, new_hot_side, names=None) -> dict[str, np.ndarray]:
    """{name: [n_users, K] item_idx} for the registry entries whose candidates are present."""
    base = v4.base_list(c, v4.V40) if "sasrec" in c and "ease" in c else None
    out = {}
    for name in names or SERVING_V41:
        b = SERVING_V41[name]["build"]
        if b.startswith("own:"):
            if b[4:] in c:
                out[name] = v4.own_top(c[b[4:]])
        elif b == "h1" and base is not None:
            out[name] = base
        elif b == "h1_new_hot" and base is not None:
            out[name] = v4.apply_hybrid(v4.NEW_HOT_SLOT, c, base, new_hot_side(base))
    return out


def gate(tops: dict[str, np.ndarray], sp: v4.Split, report: dict) -> dict:
    """Offline ndcg@K (warm, full, cold) of each exported list vs the v4 report (protocol B, test)."""
    out = {}
    for m, top in tops.items():
        row = report.get(SERVING_V41[m]["gate"])
        got = {v: round(v4._view_ndcg(top, sp, v), 6) for v in VIEWS}
        if row is None:
            out[m] = {"ndcg": got, "report": None, "ok": False}
            continue
        want = {v: row[f"{v}_ndcg@{v4.K}"]["mean"] for v in VIEWS}
        out[m] = {"ndcg": got, "report": want, "ok": all(abs(got[v] - want[v]) <= SERVING_TOL for v in VIEWS),
                  "recall@20_full": row[f"full_recall@{v4.K}"]["mean"] if f"full_recall@{v4.K}" in row else None}
    return out


_TOK = re.compile(r"[^a-z0-9]+")


def _tok(x, prefix: str = "") -> str:
    return prefix + _TOK.sub("_", str(x).strip().lower())


def tag_tokens(row) -> list[str]:
    """Same normalisation as the v2 CB (models.cb_tfidf.tag_tokens): tags as is, genres g_*, categories c_*."""
    toks = []
    for col, prefix in (("tags", ""), ("genres", "g_"), ("categories", "c_")):
        vals = row.get(col) if hasattr(row, "get") else None
        if vals is None or (isinstance(vals, float) and np.isnan(vals)):
            continue
        toks += [_tok(t, prefix) for t in vals if str(t).strip()]
    return list(dict.fromkeys(t for t in toks if t.strip("_")))


def tag_matrix(cat: pd.DataFrame, min_df: int = 2):
    """cat sorted by item_idx -> (X L2-normalised binary TF-IDF CSR [n, V], idf [V], vocab). Spark IDF formula
    log((m+1)/(df+1)) as in the v2 CB, so Demo.for_new_user keeps its behaviour."""
    from scipy import sparse

    from steam_rec.models.cb_tfidf import l2_rows

    docs = [tag_tokens(r) for r in cat.to_dict("records")]
    df: dict[str, int] = {}
    for d in docs:
        for t in d:
            df[t] = df.get(t, 0) + 1
    vocab = sorted((t for t, n in df.items() if n >= min_df), key=lambda t: (-df[t], t))
    col = {t: i for i, t in enumerate(vocab)}
    rows, cols = [], []
    for i, d in enumerate(docs):
        for t in d:
            if t in col:
                rows.append(i)
                cols.append(col[t])
    m = len(docs)
    x = sparse.csr_matrix((np.ones(len(rows), np.float32), (rows, cols)), shape=(m, max(1, len(vocab))))
    idf = np.log((m + 1) / (np.array([df[t] for t in vocab], np.float64) + 1)).astype(np.float32)
    return l2_rows(x @ sparse.diags(idf)).astype(np.float32).tocsr(), idf, vocab


def _catalog(ctx: Ctx) -> pd.DataFrame:
    from pyspark.sql import functions as F

    cat = ctx.read(ctx.silver("game_catalog"))
    items = ctx.read(ctx.art(v4.NS, "inputs", "items"))
    keep = [c for c in ("app_id", "title", "rating", "positive_ratio", "price_final", "tags", "categories")
            if c in cat.columns]
    icols = ["item_idx", "app_id", "cold"] + [c for c in ("genres", "avail") if c in items.columns]
    df = (cat.select(*keep).join(items.select(*icols), "app_id")
          .withColumn("indexed", ~F.col("cold")).drop("cold").toPandas())
    return df.sort_values("item_idx").reset_index(drop=True)


def _popularity(d: v4.V4Data, cutoff: int) -> pd.DataFrame:
    from steam_rec.models.pop_recent import scores_ext

    daily = d.daily()
    before = daily[daily["day"] < cutoff]
    pop_all = np.bincount(before["item_idx"].to_numpy(), weights=before["n"].to_numpy(np.float64), minlength=d.n_ext)
    pop_30 = scores_ext(daily, cutoff, v4.NEW["pop_recent_ext"]["days"], d.n_ext)
    return pd.DataFrame({"item_idx": np.arange(d.n_ext), "pop_all": pop_all.astype(np.float32),
                         "pop_30d": pop_30.astype(np.float32)})


# ------------------------------------------------------------------ "Because you played X" + play history
N_NEIGHBORS = 50          # EASE neighbours kept per indexed game (the web shows ~12 after masking the history)
EASE_GATE_TOL = 5e-4      # CPU fp64 inversion vs the GPU fit of the report: ranking ties may differ slightly


def history_frame(ctx: Ctx, users: np.ndarray, apps: set[int]) -> pd.DataFrame:
    """Every review of the bundle's users before t_test (Silver: positives and negatives, playtime hours), games of
    the extended catalog only. Source of the history page and of X (most played / latest positive)."""
    from pyspark.sql import functions as F

    t_test = ctx.cfg.split.t_test
    u = ctx.spark.createDataFrame(pd.DataFrame({"user_id": users.astype(np.int64)}))
    rec = (ctx.read(ctx.silver("recommendations")).filter(F.col("date") < F.lit(t_test).cast("date"))
           .join(F.broadcast(u), "user_id")
           .select("user_id", "app_id", "date", "is_recommended", F.col("hours").cast("float").alias("hours")))
    df = rec.toPandas()
    df = df[df["app_id"].isin(apps)]
    df["date"] = pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d")
    return df.sort_values(["user_id", "date", "app_id"], ascending=[True, False, True], kind="stable").reset_index(
        drop=True)


def ease_weights(d: v4.V4Data, lam: float) -> np.ndarray:
    """EASE B (protocol B: train+val positives, binary), the item-item model inside H1. CPU fp64 inversion."""
    from steam_rec.models import gpu_common as gc
    from steam_rec.models.ease import weights_np

    with phase("v4.serving.ease_gram"):
        g = gc.gram(d.d3.fit["trainval"].Xb, None)
    with phase("v4.serving.ease_inv", lam=lam):
        b = weights_np(g, lam)
    del g
    return b


def ease_gate(b: np.ndarray, d: v4.V4Data, sp: v4.Split, want: float, batch: int = 2048) -> dict:
    """Re-score the warm view of the test split with B (mask = history before t_test): ndcg@K must equal the
    report's EASE protocol-B warm value, so the neighbours come from the very model that was benchmarked."""
    from steam_rec.evaluation import bootstrap as bs

    xb = d.d3.fit["trainval"].Xb
    rows, tg = sp.view("warm")
    tops = []
    for s in range(0, len(rows), batch):
        r = rows[s:s + batch]
        sc = np.asarray(xb[sp.users[r]] @ b, np.float32)
        ms = [sp.masks[i] for i in r]
        rr = np.concatenate([np.full((m < d.n_items).sum(), j) for j, m in enumerate(ms)]).astype(int)
        cc = np.concatenate([m[m < d.n_items] for m in ms]).astype(int)
        tops.append(v4._topk(sc, rr, cc, v4.K)[0])
    got = float(bs.per_user(np.concatenate(tops), tg, v4.K)[f"ndcg@{v4.K}"].mean())
    return {"warm_ndcg": round(got, 6), "report": want, "ok": abs(got - want) <= EASE_GATE_TOL}


def neighbors_frame(b: np.ndarray, app_ids: np.ndarray, k: int = N_NEIGHBORS, chunk: int = 4096) -> pd.DataFrame:
    """Top-k items j by B[i, j] for every indexed item i (score of j for a user who has only i): 'because you played i'.
    Items with no positive weight are left out."""
    n = b.shape[0]
    src, dst, rank, score = [], [], [], []
    for s in range(0, n, chunk):
        blk = np.array(b[s:s + chunk], np.float32, copy=True)
        blk[np.arange(len(blk)), np.arange(s, s + len(blk))] = -np.inf
        kk = min(k, n - 1)
        idx = np.argpartition(-blk, kk - 1, axis=1)[:, :kk]
        val = np.take_along_axis(blk, idx, axis=1)
        o = np.argsort(-val, axis=1, kind="stable")
        idx, val = np.take_along_axis(idx, o, axis=1), np.take_along_axis(val, o, axis=1)
        keep = val > 0
        rr = np.repeat(np.arange(s, s + len(blk)), kk).reshape(len(blk), kk)
        src.append(rr[keep])
        dst.append(idx[keep])
        score.append(val[keep])
        rank.append(np.broadcast_to(np.arange(1, kk + 1), idx.shape)[keep])
    src, dst = np.concatenate(src), np.concatenate(dst)
    return pd.DataFrame({"app_id": app_ids[src].astype(np.int32), "neighbor_app_id": app_ids[dst].astype(np.int32),
                         "rank": np.concatenate(rank).astype(np.int16), "score": np.concatenate(score).astype(np.float32)})


def build_extras(ctx: Ctx, d: v4.V4Data, sp: v4.Split, users: np.ndarray, report: dict) -> tuple[dict, dict]:
    """{name: DataFrame} for history.parquet and item_neighbors.parquet, plus manifest info. The neighbour table is
    cached in the lake (v4/serving_extra/) so a re-run of the stage does not invert the Gram matrix again."""
    from steam_rec.models.gpu_common import read_parquet

    apps = set(d.items["app_id"].astype(int))
    with phase("v4.serving.history"):
        hist = history_frame(ctx, users, apps)
    key = ctx.art(v4.NS, "serving_extra", "item_neighbors.parquet")
    info_key = ctx.art(v4.NS, "serving_extra", "item_neighbors.json")
    if ctx.store.exists(info_key):
        nb, info = read_parquet(ctx, key), ctx.get_json(info_key)
    else:
        lam = float(ctx.get_json(ctx.art("v3", "selection", "ease.json"))["params"]["lam"])
        b = ease_weights(d, lam)
        info = {"model": "ease", "lam": lam, "protocol": "B (train+val)", "k": N_NEIGHBORS}
        if "ease" in report:
            info["gate"] = ease_gate(b, d, sp, report["ease"][f"warm_ndcg@{v4.K}"]["mean"])
            LOG.info("v4 serving EASE gate: %s", info["gate"])
            if not v4.DRY and not info["gate"]["ok"]:
                raise RuntimeError(f"EASE weights do not reproduce the report: {info['gate']}")
        with phase("v4.serving.neighbors"):
            nb = neighbors_frame(b, d.items["app_id"].to_numpy()[:d.n_items])
        del b
        ctx.write(ctx.spark.createDataFrame(nb).coalesce(1), key)
        ctx.put_json(info_key, info)
    info = {**info, "rows": len(nb), "items": int(nb["app_id"].nunique())}
    hinfo = {"rows": len(hist), "users": int(hist["user_id"].nunique()),
             "positive_share": round(float(hist["is_recommended"].mean()), 4) if len(hist) else None}
    return {"history.parquet": hist, "item_neighbors.parquet": nb}, {"history": hinfo, "item_neighbors": info}


def run_v4_serving(ctx: Ctx) -> dict:
    import pyarrow as pa
    import pyarrow.parquet as pq

    from steam_rec.common.run_id import git_commit
    from steam_rec.models.gpu_common import lake_path
    from steam_rec.storage.store import sha256_file

    d = v4._v4(ctx)
    sp = d.split["test"]
    c = v4._cands(ctx, "B", "test")
    glob = v4.new_hot_global(d.daily(), d.cut["test"], v4.NEW_HOT_DAYS, d.rel())
    with phase("v4.serving.systems"):
        tops = build_systems(c, lambda base: {v4.NEW_HOT_SLOT["src"]: v4.personal_list(glob, sp.masks, base)})
    missing = [m for m in SERVING_V41 if m not in tops]
    report = ctx.get_json(ctx.art(v4.NS, "report", "metrics.json"))["B"]
    g = gate(tops, sp, report)
    LOG.info("v4 serving gate: %s (missing: %s)", {m: x["ok"] for m, x in g.items()}, missing)
    if not v4.DRY and (missing or not all(x["ok"] for x in g.values())):
        raise RuntimeError(f"v4-serving lists do not reproduce the v4 report: missing={missing} "
                           f"{ {m: x for m, x in g.items() if not x['ok']} }")

    rows = np.flatnonzero(sp.flags["full"])
    umap = ctx.read(ctx.gold("id_map_users")).select("user_idx", "user_id").toPandas()
    user_ids = umap.set_index("user_idx")["user_id"]
    app_ids = d.items.set_index("item_idx")["app_id"]
    out = lake_path(ctx, ctx.art(OUT))
    (out / "topk").mkdir(parents=True, exist_ok=True)
    users = np.sort(user_ids.loc[sp.users[rows]].to_numpy(np.int64))
    pq.write_table(pa.table({"user_id": pa.array(users, pa.int64())}), out / "users.parquet", compression="zstd")
    schema = pa.schema([("user_id", pa.int64()), ("app_id", pa.int32()), ("rank", pa.int16()), ("model", pa.string())])
    models, files = {}, {}
    order = {m: i for i, m in enumerate(SERVING_V41)}
    for m in sorted(tops, key=lambda x: order[x]):
        top = tops[m][rows]
        df = v3._topk_frame(sp.users[rows], top, user_ids, app_ids, m).sort_values(["user_id", "rank"], kind="stable")
        f = f"topk/{m}.parquet"
        pq.write_table(pa.Table.from_pandas(df[schema.names], schema=schema, preserve_index=False), out / f,
                       compression="zstd")
        e = SERVING_V41[m]
        models[m] = {"label": e["label"], "group": e["group"], "default": bool(e.get("default")),
                     "order": order[m], "description": e["description"], "file": f, "kafka": True,
                     "rows": len(df), "users": int(df["user_id"].nunique()),
                     "cold_share": round(float((top >= d.n_items).sum() / max(1, (top >= 0).sum())), 4),
                     "offline_test_B": {**g[m]["ndcg"], "recall@20_full": g[m].get("recall@20_full")},
                     "gate_ok": g[m]["ok"], "source": f"v4/cand/*_B_test.npz -> {e['build']}"}

    with phase("v4.serving.catalog"):
        cat = _catalog(ctx)
        x, idf, vocab = tag_matrix(cat)
        pop = _popularity(d, d.cut["test"])
        cat = cat.merge(pop, on="item_idx", how="left")
        assert (cat["item_idx"].to_numpy() == np.arange(len(cat))).all(), "catalog rows must be item_idx 0..n_ext-1"
    from scipy import sparse

    sparse.save_npz(out / "cb_x_tag.npz", x)
    np.save(out / "cb_tag_idf.npy", idf)
    (out / "cb_tag_vocab.json").write_text(json.dumps(vocab), encoding="utf-8")
    pop_cols = ["app_id", "pop_all", "pop_30d"]
    pq.write_table(pa.Table.from_pandas(cat[pop_cols], preserve_index=False), out / "popularity.parquet",
                   compression="zstd")
    cat_cols = [c for c in ("app_id", "item_idx", "title", "rating", "positive_ratio", "price_final", "tags",
                            "genres", "categories", "indexed", "avail") if c in cat.columns]
    if "avail" in cat.columns:   # ISO date string, null for indexed games (no NaT in an object column)
        cat["avail"] = pd.to_datetime(cat["avail"]).dt.strftime("%Y-%m-%d")
    pq.write_table(pa.Table.from_pandas(cat[cat_cols], preserve_index=False), out / "catalog.parquet",
                   compression="zstd")

    with phase("v4.serving.extras"):
        extras, extra_info = build_extras(ctx, d, sp, users, report)
    for name, df in extras.items():
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), out / name, compression="zstd")

    for p in sorted(out.rglob("*")):
        if p.is_file() and p.name != "manifest.json":
            rel = p.relative_to(out).as_posix()
            files[rel] = {"sha256": sha256_file(p), "bytes": p.stat().st_size}
    t_test = ctx.cfg.split.t_test
    default = next((m for m in models if models[m]["default"]), next(iter(models)))   # DRY runs may lack h1
    man = {"version": VERSION, "run_id": ctx.run_id, "git_commit": git_commit(), "k": v4.K, "cutoff": t_test,
           "protocol": (f"B: fit on train+val (< {t_test}), mask = items reviewed before {t_test}, top-{v4.K} over "
                        f"the extended catalog (games available before {t_test}) for the {len(users)} users of the "
                        "v4 full view (test)"),
           "n_users": len(users), "n_indexed_items": d.n_items, "n_ext_items": d.n_ext, "default_model": default,
           "groups": GROUP_ORDER, "models": models, "catalog_rows": len(cat), "cb_vocab": len(vocab),
           "because": {"file": "item_neighbors.parquet", "history": "history.parquet", **extra_info},
           "files": files}
    (out / "manifest.json").write_text(json.dumps(man, indent=2, default=str), encoding="utf-8")
    LOG.info("v4 serving bundle: %d models, %d users, %.1f MB", len(models), len(users),
             sum(f["bytes"] for f in files.values()) / 1e6)
    return {"models": len(models), "users": len(users), "gate": {m: x["ok"] for m, x in g.items()},
            "mb": round(sum(f["bytes"] for f in files.values()) / 1e6, 1)}
