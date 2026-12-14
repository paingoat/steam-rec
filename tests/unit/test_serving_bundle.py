"""serving.bundle: lazy per-model top-K (LRU), fallback, backfill and CB tags over a tiny fake serving bundle."""

import json

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from scipy import sparse

from steam_rec.serving.bundle import ServingBundle, ServingDemo, has_bundle

MODELS = {"h1": [103, 102, 101], "h1_new_hot": [103, 102, 900], "sasrec": [101, 103, 102],
          "pop_recent_ext": [900, 104, 105], "als_spark": [100, 101]}   # user 7; als_spark short (2 items)


def write_bundle(root):
    """Games 100..105 (indexed, item_idx 0..5) + 900 (cold, item_idx 6); users 3 and 7; K = 3."""
    (root / "topk").mkdir(parents=True)
    pq.write_table(pa.table({"user_id": pa.array([3, 7], pa.int64())}), root / "users.parquet")
    apps = [100, 101, 102, 103, 104, 105, 900]
    n = len(apps)
    pq.write_table(pa.table({
        "app_id": pa.array(apps, pa.int32()), "item_idx": list(range(n)), "title": [f"g{a}" for a in apps],
        "rating": ["ok"] * n, "positive_ratio": [90] * n, "price_final": [0.0] * n,
        "tags": [["a"]] * (n - 1) + [["g_action"]],   # 900: its first tag matches 101's g_action column of the CB
        "genres": [["Action"]] * n, "indexed": [True] * 6 + [False]}), root / "catalog.parquet")
    pq.write_table(pa.table({"app_id": pa.array(apps, pa.int32()),
                             "pop_all": [60.0, 50, 40, 30, 20, 10, 0], "pop_30d": [1.0, 2, 3, 4, 5, 6, 99]}),
                   root / "popularity.parquet")
    x = np.zeros((n, 2), np.float32)
    x[:, 0] = 1.0
    x[[1, 6], 1] = 1.0
    sparse.save_npz(root / "cb_x_tag.npz", sparse.csr_matrix(x))
    np.save(root / "cb_tag_idf.npy", np.ones(2, np.float32))
    (root / "cb_tag_vocab.json").write_text(json.dumps(["a", "g_action"]))
    models = {}
    for i, (m, apps_7) in enumerate(MODELS.items()):
        rows = [(3, 104, 1)] + [(7, a, r) for r, a in enumerate(apps_7, 1)]
        pq.write_table(pa.table({"user_id": pa.array([r[0] for r in rows], pa.int64()),
                                 "app_id": pa.array([r[1] for r in rows], pa.int32()),
                                 "rank": pa.array([r[2] for r in rows], pa.int16()), "model": [m] * len(rows)}),
                       root / f"topk/{m}.parquet")
        models[m] = {"label": m.upper(), "group": "legacy" if m == "als_spark" else "hybrid", "order": i,
                     "default": m == "h1", "file": f"topk/{m}.parquet", "description": m}
    # user 7 history (newest first): 100 played 500 h (positive), 103 recent positive, 104 recent negative
    pq.write_table(pa.table({"user_id": pa.array([7, 7, 7, 3], pa.int64()), "app_id": pa.array([104, 103, 100, 102], pa.int32()),
                             "date": ["2022-10-20", "2022-10-10", "2021-01-01", "2022-05-05"],
                             "is_recommended": [False, True, True, True], "hours": pa.array([900.0, 3.0, 500.0, 1.0], pa.float32())}),
                   root / "history.parquet")
    # EASE neighbours: 100 -> 103 (already reviewed), 101, 105; 103 -> 102; 900 (cold) has none
    nb = [(100, 103, 1), (100, 101, 2), (100, 105, 3), (103, 102, 1)]
    pq.write_table(pa.table({"app_id": pa.array([r[0] for r in nb], pa.int32()),
                             "neighbor_app_id": pa.array([r[1] for r in nb], pa.int32()),
                             "rank": pa.array([r[2] for r in nb], pa.int16()), "score": [0.5] * len(nb)}),
                   root / "item_neighbors.parquet")
    files = {f: {} for f in ("history.parquet", "item_neighbors.parquet")}
    (root / "manifest.json").write_text(json.dumps({"version": "v4.1", "run_id": "srv-test", "k": 3,
                                                    "default_model": "h1", "models": models, "files": files}))
    return root


@pytest.fixture
def sd(tmp_path):
    return ServingDemo(write_bundle(tmp_path / "srv"), k=3, cache_size=2)


def test_has_bundle(tmp_path):
    assert not has_bundle(tmp_path) and has_bundle(write_bundle(tmp_path / "b"))


def test_models_from_manifest_default_first(sd):
    assert sd.models[0] == sd.default_model == "h1" and set(sd.models) == set(MODELS)
    assert sd.known == {3, 7} and sd.run_id == "srv-test" and sd.legacy_models == []


def test_topk_is_lazy_and_lru_bounded(sd):
    b = sd.bundle
    assert b.loads == 0 and b.cached() == []
    for m in ("h1", "sasrec", "h1", "h1_new_hot"):
        sd.for_user(7, m)
    assert b.loads == 3 and b.cached() == ["h1", "h1_new_hot"]         # sasrec evicted (cache_size 2)
    sd.for_user(7, "sasrec")
    assert b.loads == 4
    assert b.topk("h1").dtype == np.int32 and b.topk("h1").shape == (2, 3)


def test_precomputed_rank_order_and_cold_flag(sd):
    res = sd.for_user(7, "h1_new_hot")
    assert res["mode"] == "precomputed:h1_new_hot" and res["run_id"] == "srv-test"
    assert [r["app_id"] for r in res["items"]] == [103, 102, 900]
    assert [r["indexed"] for r in res["items"]] == [True, True, False]
    assert all(r["score"] is None for r in res["items"])
    assert [r["app_id"] for r in sd.for_user(7)["items"]] == [103, 102, 101]   # default h1


def test_short_list_and_exclude_backfill_from_pop_recent_ext(sd):
    res = sd.for_user(7, "als_spark")
    assert [r["app_id"] for r in res["items"]] == [100, 101, 900]
    assert [r["source"] for r in res["items"]] == ["als_spark", "als_spark", "pop_recent_ext-backfill"]
    res = sd.for_user(7, "h1", exclude_app_ids=[102])
    assert [r["app_id"] for r in res["items"]] == [103, 101, 900]


def test_unknown_user_falls_back_to_recent_popularity(sd):
    res = sd.for_user(999, exclude_app_ids=[900])
    assert res["mode"] == "fallback:popularity (history-masked)"
    assert [r["app_id"] for r in res["items"]] == [105, 104, 103]       # pop_30d order, 900 excluded
    assert sd.for_user(999)["items"][0]["app_id"] == 900                 # new hot game first


def test_unknown_model_is_rejected(sd):
    with pytest.raises(ValueError, match="unknown model"):
        sd.for_user(7, "two_tower")


def test_new_user_tags_cover_cold_games(sd):
    res = sd.for_new_user(["g_action", "zzz"])
    assert res["mode"] == "cold-start:tags" and res["unknown_tags"] == ["zzz"]
    assert {r["app_id"] for r in res["items"]} == {101, 900}            # the extended catalog, cold game included
    assert sd.for_new_user(["zzz"])["mode"] == "fallback:popularity (no known tags)"


def test_search_frame_has_pop_and_indexed(sd):
    g = sd.games
    assert g.loc[100, "pop"] == 60.0 and not g.loc[900, "indexed"] and g.loc[900, "title"] == "g900"


def test_bundle_rejects_user_outside_users(tmp_path):
    root = write_bundle(tmp_path / "b")
    pq.write_table(pa.table({"user_id": pa.array([5], pa.int64()), "app_id": pa.array([100], pa.int32()),
                             "rank": pa.array([1], pa.int16()), "model": ["h1"]}), root / "topk/h1.parquet")
    with pytest.raises(ValueError, match="outside users"):
        ServingBundle(root).topk("h1")


def test_open_demo_prefers_the_bundle(tmp_path):
    from steam_rec.serving.demo import open_demo

    d = open_demo(None, None, k=3, serving_dir=write_bundle(tmp_path / "b"))
    assert isinstance(d, ServingDemo) and d.default_model == "h1"


def test_history_newest_first_and_by_hours(sd):
    h = sd.history(7)
    assert [i["app_id"] for i in h["items"]] == [104, 103, 100] and h["stats"]["games"] == 3
    assert h["stats"]["hours"] == 1403.0 and h["stats"]["positive"] == 2
    assert [i["app_id"] for i in sd.history(7, sort="hours")["items"]] == [104, 100, 103]
    assert sd.history(999)["items"] == [] and sd.history(999)["known"] is False


def test_because_most_played_positive_and_recent_positive(sd):
    rows = sd.because(7, k=3)["rows"]
    assert [(r["kind"], r["anchor"]["app_id"]) for r in rows] == [("most_played", 100), ("recent_positive", 103)]
    # 100 played 500 h (the 900 h game 104 was reviewed negatively); neighbour 103 is already in the history
    assert [i["app_id"] for i in rows[0]["items"]][:2] == [101, 105]
    assert [i["source"] for i in rows[0]["items"]][:2] == ["ease", "ease"]
    assert 102 in [i["app_id"] for i in rows[1]["items"]]
    assert sd.because(999)["rows"] == []


def test_because_cold_anchor_uses_tags(tmp_path):
    root = write_bundle(tmp_path / "b")
    pq.write_table(pa.table({"user_id": pa.array([7], pa.int64()), "app_id": pa.array([900], pa.int32()),
                             "date": ["2022-10-01"], "is_recommended": [True], "hours": pa.array([5.0], pa.float32())}),
                   root / "history.parquet")
    row = ServingDemo(root, k=3).because(7)["rows"][0]
    assert row["anchor"]["indexed"] is False and [i["app_id"] for i in row["items"]] == [101]
    assert row["items"][0]["source"] == "cb-tags"
