"""Shared fixtures: a tiny fake demo lake (6 games, one known user) for serving/web tests, without (`demo`) and with
(`demo_v41`) the v4.1 top-K of data/replay."""

import json

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from scipy import sparse

from steam_rec.storage.arrays import put_npy, put_npz
from steam_rec.storage.store import LocalStore

RUN = "20990101T000000Z-test"


def _write(store, tmp_path, key, table):
    f = tmp_path / "t.parquet"
    pq.write_table(table, f)
    store.put_file(f, f"artifacts/{RUN}/{key}/part-0.parquet")


def _v2_demo(tmp_path, monkeypatch, stream_dir):
    import steam_rec.serving.demo as dm

    monkeypatch.setattr(dm, "CACHE", tmp_path / "cache")
    # never pick up the real data/replay of the machine running the tests
    monkeypatch.setattr(dm, "STREAM_DIR", tmp_path / "no-replay")
    store = LocalStore(tmp_path / "lake")
    n = 6  # item_idx 0..5 -> app_id 100..105; popularity descending by item_idx
    _write(store, tmp_path, "catalog", pa.table({
        "item_idx": list(range(n)), "app_id": [100 + i for i in range(n)], "title": [f"g{i}" for i in range(n)],
        "rating": ["ok"] * n, "positive_ratio": [90] * n, "price_final": [0.0] * n, "tags": [["a"]] * n}))
    # known user 7: ALS top-K = 100, 101; popularity list = 102, 103, 104
    _write(store, tmp_path, "topk", pa.table({
        "user_id": [7] * 5, "app_id": [100, 101, 102, 103, 104], "rank": [1, 2, 1, 2, 3],
        "score": [0.9, 0.8, 5.0, 4.0, 3.0], "model": ["als", "als", "popularity", "popularity", "popularity"],
        "run_id": [RUN] * 5}))
    _write(store, tmp_path, "topk_users", pa.table({"user_id": [7], "user_idx": [0]}))
    put_npy(store, f"artifacts/{RUN}/models/popularity.npy", np.array([6, 5, 4, 3, 2, 1], np.float32))
    # vocab like v2: plain tag + genre (g_) + category (c_) tokens
    x = np.zeros((n, 3), np.float32)
    x[:, 0] = 1.0
    x[:3, 1] = 1.0
    put_npz(store, f"artifacts/{RUN}/models/cb_x_tag.npz", sparse.csr_matrix(x))
    put_npy(store, f"artifacts/{RUN}/models/cb_tag_idf.npy", np.ones(3, np.float32))
    store.put_text(f"artifacts/{RUN}/models/cb_tag_vocab.json", json.dumps(["a", "g_action", "c_single_player"]))
    return dm.Demo(None, store, RUN, k=3, stream_dir=stream_dir)


@pytest.fixture
def demo(tmp_path, monkeypatch):
    return _v2_demo(tmp_path, monkeypatch, None)


@pytest.fixture
def demo_v41(tmp_path, monkeypatch):
    """v2 lake + fake data/replay: user 7 has h1 = 103, 102, 101 and h1_new_hot = 103, 102, 900 (900 is a cold game,
    outside the CF index); pop_recent_ext = 900, 104, 105."""
    sd = tmp_path / "replay"
    sd.mkdir()
    lists = {"h1": [103, 102, 101], "h1_new_hot": [103, 102, 900], "pop_recent_ext": [900, 104, 105]}
    rows = [(7, a, r, m) for m, apps in lists.items() for r, a in enumerate(apps, 1)]
    rows.reverse()  # unsorted on disk: Demo must order by user, model, rank itself
    pq.write_table(pa.table({"user_id": pa.array([r[0] for r in rows], pa.int64()),
                             "app_id": pa.array([r[1] for r in rows], pa.int32()),
                             "rank": pa.array([r[2] for r in rows], pa.int16()), "model": [r[3] for r in rows],
                             "run_id": ["v41-test"] * len(rows)}), sd / "topk_stream.parquet")
    apps = [100 + i for i in range(6)] + [900]
    pq.write_table(pa.table({"app_id": pa.array(apps, pa.int32()), "title": [f"g{a}" for a in apps],
                             "rating": ["ok"] * 7, "positive_ratio": pa.array([90] * 7, pa.int32()),
                             "price_final": [0.0] * 7, "tags": [["a"]] * 7, "indexed": [True] * 6 + [False]}),
                   sd / "catalog.parquet")
    (sd / "stream_manifest.json").write_text(json.dumps(
        {"run_id": "v41-test", "models": {m: {} for m in ("sasrec", "pop_recent_ext", "h1", "h1_new_hot")}}))
    return _v2_demo(tmp_path, monkeypatch, sd)
