"""v4-serving (unified serving bundle v4.1) and v4-legacy (v2 Spark models on protocol B), on a tiny lake."""

import json

import numpy as np
import pandas as pd
import pytest
from test_eval_v4 import _stream_lake

from steam_rec.pipelines import eval_v4 as v4
from steam_rec.pipelines import eval_v4_legacy as v4l
from steam_rec.pipelines import serving_v41 as sv

PRESENT = ["h1", "h1_new_hot", "sasrec", "ease", "pop_recent_ext"]


def _report(tops, sp):
    return {sv.SERVING_V41[m]["gate"]: {**{f"{v}_ndcg@20": {"mean": round(v4._view_ndcg(t, sp, v), 6)}
                                           for v in sv.VIEWS}, "full_recall@20": {"mean": 0.5}}
            for m, t in tops.items()}


def _extras_lake(spark, ctx, d, monkeypatch):
    """Silver reviews (history page / X) and train+val positives (EASE neighbours) for the 6 fixture users:
    every user plays items 1 and 2 together, users 0-2 also play 3 with 4 -> 2 is 1's neighbour, 4 is 3's."""
    import datetime as dt
    from types import SimpleNamespace

    from steam_rec.models.gpu_common import FitData

    rows = []
    for u in range(6):
        rows += [(u, 1), (u, 2)] + ([(u, 3), (u, 4)] if u < 3 else [])
    inter = pd.DataFrame({"user_idx": [r[0] for r in rows], "item_idx": [r[1] for r in rows],
                          "confidence": 1.0, "day": v4._day("2022-10-01"), "review_id": range(len(rows))})
    d.d3 = SimpleNamespace(fit={"trainval": FitData(inter, 6, d.n_items, v4._day("2022-11-01"))})
    ctx.put_json(ctx.art("v3", "selection", "ease.json"), {"params": {"lam": 1.0}})
    monkeypatch.setattr(sv, "EASE_GATE_TOL", 1.0)   # fixture report numbers come from random candidates, not EASE
    d0 = dt.date(2022, 10, 1)
    rev = [(1000, 500 + 1, d0, True, 300.0), (1000, 500 + 2, d0 + dt.timedelta(days=5), True, 2.0),
           (1000, 500 + 3, d0 + dt.timedelta(days=9), False, 50.0), (1001, 500 + 2, d0, True, 10.0),
           (1000, 500 + 4, dt.date(2022, 11, 5), True, 1.0)]   # after t_test: not history
    spark.createDataFrame(rev, "user_id long, app_id int, date date, is_recommended boolean, hours double").write.parquet(
        ctx.uri(ctx.silver("recommendations")))


def _lake(spark, tmp_path, monkeypatch):
    ctx, d, glob, _ = _stream_lake(spark, tmp_path, monkeypatch)
    _extras_lake(spark, ctx, d, monkeypatch)
    monkeypatch.setattr(sv, "SERVING_V41", {m: sv.SERVING_V41[m] for m in PRESENT})
    sp = d.split["test"]
    tops = sv.build_systems(v4._cands(ctx, "B", "test"),
                            lambda base: {v4.NEW_HOT_SLOT["src"]: v4.personal_list(glob, sp.masks, base)})
    return ctx, d, tops


def test_build_systems_matches_stream_export(spark, tmp_path, monkeypatch):
    ctx, d, tops = _lake(spark, tmp_path, monkeypatch)
    assert set(tops) == set(PRESENT)
    sp = d.split["test"]
    glob = v4.new_hot_global(d.daily(), d.cut["test"], v4.NEW_HOT_DAYS, d.rel())
    old = v4.stream_systems(v4._cands(ctx, "B", "test"),
                            lambda base: {v4.NEW_HOT_SLOT["src"]: v4.personal_list(glob, sp.masks, base)})
    for m in PRESENT:   # same lists as the v4.1 Kafka export
        assert np.array_equal(tops[m], old[m]), m


def test_serving_bundle_layout(spark, tmp_path, monkeypatch):
    import pyarrow.parquet as pq
    from scipy import sparse

    from steam_rec.models.gpu_common import lake_path

    ctx, d, tops = _lake(spark, tmp_path, monkeypatch)
    ctx.put_json(ctx.art(v4.NS, "report", "metrics.json"), {"B": _report(tops, d.split["test"])})
    out = sv.run_v4_serving(ctx)
    assert out["models"] == len(PRESENT) and all(out["gate"].values())
    root = lake_path(ctx, ctx.art(sv.OUT))
    man = json.loads((root / "manifest.json").read_text())
    assert man["default_model"] == "h1" and next(iter(man["models"])) == "h1"
    users = pq.read_table(root / "users.parquet").column("user_id").to_numpy()
    assert list(users) == [1000, 1001, 1002, 1003]                 # full view, sorted by user_id
    for m, info in man["models"].items():
        t = pq.read_table(root / info["file"]).to_pandas()
        assert set(t["user_id"]) == set(users) and (t["model"] == m).all()
        for u, g in t.groupby("user_id"):
            assert list(g["rank"]) == list(range(1, 21)) and g["app_id"].is_unique
        assert info["gate_ok"] and info["offline_test_B"]["full"] == round(
            v4._view_ndcg(tops[m], d.split["test"], "full"), 6)
    for f, meta in man["files"].items():
        assert (root / f).stat().st_size == meta["bytes"]
    cat = pq.read_table(root / "catalog.parquet").to_pandas()
    assert list(cat["item_idx"]) == list(range(d.n_ext)) and cat["indexed"].sum() == d.n_items
    x = sparse.load_npz(root / "cb_x_tag.npz")
    vocab = json.loads((root / "cb_tag_vocab.json").read_text())
    assert x.shape == (d.n_ext, len(vocab)) and vocab == ["rpg"]
    pop = pq.read_table(root / "popularity.parquet").to_pandas()
    assert len(pop) == d.n_ext and pop["pop_30d"].max() >= 50       # the cold new release is the hottest


def test_serving_gate_fails_on_mismatch_and_on_missing(spark, tmp_path, monkeypatch):
    ctx, d, tops = _lake(spark, tmp_path, monkeypatch)
    rep = _report(tops, d.split["test"])
    rep[sv.SERVING_V41["h1"]["gate"]]["cold_ndcg@20"]["mean"] += 0.01
    ctx.put_json(ctx.art(v4.NS, "report", "metrics.json"), {"B": rep})
    with pytest.raises(RuntimeError, match="do not reproduce"):
        sv.run_v4_serving(ctx)
    monkeypatch.setattr(sv, "SERVING_V41", {**sv.SERVING_V41, "ials": {"build": "own:ials", "gate": "ials"}})
    ctx.put_json(ctx.art(v4.NS, "report", "metrics.json"), {"B": _report(tops, d.split["test"])})
    with pytest.raises(RuntimeError, match="missing=\\['ials'\\]"):
        sv.run_v4_serving(ctx)


def test_tag_tokens_follow_v2_normalisation():
    row = {"tags": ["Open World", "Rogue-like", " RPG "], "genres": ["Action"], "categories": ["Single-player"]}
    assert sv.tag_tokens(row) == ["open_world", "rogue_like", "rpg", "g_action", "c_single_player"]
    cat = pd.DataFrame({"tags": [["RPG", "Indie"], ["RPG"], ["Puzzle"]], "genres": [["Action"], None, ["Action"]]})
    x, idf, vocab = sv.tag_matrix(cat, min_df=1)
    assert np.allclose(np.asarray(x.multiply(x).sum(1)).ravel(), 1.0)
    assert idf[vocab.index("rpg")] < idf[vocab.index("indie")]       # common tokens weigh less


def test_registry_is_complete_and_ordered():
    assert [m for m, e in sv.SERVING_V41.items() if e.get("default")] == ["h1"]
    assert {e["group"] for e in sv.SERVING_V41.values()} == set(sv.GROUP_ORDER)
    singles = {e["build"][4:] for e in sv.SERVING_V41.values() if e["build"].startswith("own:")}
    assert singles == set(v4.CAND_MODELS)            # every model with candidates is served


# ------------------------------------------------------------------ v4-legacy
def test_legacy_popularity_and_cb_candidates(spark, tmp_path, monkeypatch):
    from scipy import sparse

    from steam_rec.storage.arrays import put_npz

    ctx, d, _ = _lake(spark, tmp_path, monkeypatch)
    d.unavail = {"test": np.zeros(0, np.int64)}
    ni = d.n_items
    sp = d.split["test"]
    spark.createDataFrame([(int(u),) for u in sp.users], "user_idx int").write.parquet(
        ctx.uri(ctx.art(v4.NS, "inputs", "eval_test")))
    # positives: item 3 most popular, user u reviewed item u (masked) and item 20+u (train)
    rows = [(u, 3, 1.0, "train") for u in range(6)] + [(u, 20 + u, 2.0, "val") for u in range(6)] + [(0, 4, 1.0, "train")]
    spark.createDataFrame(rows, "user_idx int, item_idx int, confidence double, split string").write.parquet(
        ctx.uri(ctx.gold("interactions")))
    hist = [(u, u, pd.Timestamp("2022-10-01").date()) for u in range(6)]
    spark.createDataFrame(hist, "user_idx int, item_idx int, date date").write.parquet(ctx.uri(ctx.gold("history")))
    knn = sparse.lil_matrix((ni, ni), dtype=np.float32)
    for u in range(6):
        knn[20 + u, 10 + u] = 0.9      # the item after the user's val positive is its target
    put_npz(ctx.store, ctx.art("models", "cb_item_knn.npz"), knn.tocsr())
    for m in ("popularity_all", "cb_tfidf"):
        info = v4l.run_v4_legacy(ctx, m)
        c = v4.load_cand(ctx, v4._cand_key(ctx, m, "B", "test"))
        top = v4.own_top(c)
        assert all(u not in top[i] for i, u in enumerate(sp.users))       # history masked
        assert (top < ni).all() and "c_items" not in c                   # never a cold game
        assert info["test"]["cold"] == 0.0
    pop = v4.own_top(v4.load_cand(ctx, v4._cand_key(ctx, "popularity_all", "B", "test")))
    assert [int(r[0]) for r in pop] == [3, 3, 3, 4, 3, 3]          # user 3 reviewed item 3: masked
    cb = v4.own_top(v4.load_cand(ctx, v4._cand_key(ctx, "cb_tfidf", "B", "test")))
    assert [int(r[0]) for r in cb] == [10 + int(u) for u in sp.users] and (cb[:, 1] == -1).all()
    assert v4l.run_v4_legacy(ctx, "cb_tfidf") == json.loads(json.dumps(info))   # second call: cached, no refit


def test_bundle_has_history_and_ease_neighbors(spark, tmp_path, monkeypatch):
    import pyarrow.parquet as pq

    from steam_rec.models.gpu_common import lake_path

    ctx, d, tops = _lake(spark, tmp_path, monkeypatch)
    ctx.put_json(ctx.art(v4.NS, "report", "metrics.json"), {"B": _report(tops, d.split["test"])})
    sv.run_v4_serving(ctx)
    root = lake_path(ctx, ctx.art(sv.OUT))
    man = json.loads((root / "manifest.json").read_text())
    assert {"history.parquet", "item_neighbors.parquet"} <= set(man["files"])
    assert man["because"]["item_neighbors"]["lam"] == 1.0 and "gate" in man["because"]["item_neighbors"]
    h = pq.read_table(root / "history.parquet").to_pandas()
    assert sorted(h["user_id"].unique()) == [1000, 1001]                 # bundle users only
    assert list(h.loc[h["user_id"] == 1000, "app_id"]) == [503, 502, 501]  # newest first, review after t_test dropped
    nb = pq.read_table(root / "item_neighbors.parquet").to_pandas()
    first = nb[nb["rank"] == 1].set_index("app_id")["neighbor_app_id"]
    assert first[501] == 502 and first[503] == 504 and (nb["app_id"] != nb["neighbor_app_id"]).all()
    assert (nb["score"] > 0).all()
    # cached: a second run reads the neighbour table instead of inverting the Gram matrix again
    monkeypatch.setattr(sv, "ease_weights", lambda *a: (_ for _ in ()).throw(AssertionError("refit")))
    sv.run_v4_serving(ctx)
