import numpy as np
import pandas as pd
import pytest
from scipy import sparse

from steam_rec.models import gpu_common as gc
from steam_rec.models.cb_emb import knn_dense
from steam_rec.models.cb_tfidf import item_knn, l2_rows
from steam_rec.models.ease import weights_np
from steam_rec.models.pop_recent import scores as pop_recent_scores
from steam_rec.models.scoring import _topk_rows


def _fd(rows, n_users=3, n_items=5, cutoff=100):
    df = pd.DataFrame(rows, columns=["user_idx", "item_idx", "confidence", "day", "review_id"])
    return gc.FitData(df, n_users, n_items, cutoff)


def test_topk_numpy_matches_reference():
    rng = np.random.default_rng(0)
    s = rng.normal(size=(20, 50)).astype(np.float32)
    s[3, :] = -np.inf
    s[4, 5:] = -np.inf
    masks = [rng.choice(50, size=rng.integers(0, 10), replace=False) for _ in range(20)]
    ref = list(_topk_rows(s.copy(), [m.tolist() for m in masks], 10))
    got = gc.topk_numpy(s, masks, 10)
    for (items, _), row in zip(ref, got, strict=True):
        assert row[row >= 0].tolist() == items


def test_topk_torch_matches_numpy():
    torch = pytest.importorskip("torch")
    rng = np.random.default_rng(1)
    s = rng.normal(size=(8, 40)).astype(np.float32)
    masks = [rng.choice(40, size=5, replace=False) for _ in range(8)]
    assert (gc.topk_torch(torch.as_tensor(s), masks, 7) == gc.topk_numpy(s, masks, 7)).all()


def test_metrics_np_matches_spark(spark):
    from steam_rec.evaluation.metrics import spark_metrics

    rng = np.random.default_rng(2)
    items = np.array([rng.choice(30, 20, replace=False) for _ in range(15)], np.int32)
    items[0, 12:] = -1
    targets = [rng.choice(30, rng.integers(1, 25), replace=False) for _ in range(15)]
    df = spark.createDataFrame([(i, [int(x) for x in r if x >= 0], [int(x) for x in t])
                                for i, (r, t) in enumerate(zip(items, targets, strict=True))],
                               "user_idx int, items array<int>, targets array<int>")
    ref = spark_metrics(df, "targets", [10, 20], 30)
    got = gc.metrics_np(items, targets, [10, 20], 30)
    for k, v in ref.items():
        assert got[k] == pytest.approx(v, abs=1e-5), k


def test_ease_closed_form():
    rng = np.random.default_rng(3)
    x = (rng.random((40, 6)) < 0.4).astype(np.float64)
    g = x.T @ x
    b = weights_np(g, 2.0)
    p = np.linalg.inv(g + 2.0 * np.eye(6))
    ref = np.eye(6) - p / np.diag(p)[None, :]
    np.fill_diagonal(ref, 0.0)
    assert np.allclose(b, ref, atol=1e-5)
    assert np.allclose(np.diag(b), 0.0)


def test_pop_recent_window():
    fd = _fd([(0, 1, 1.0, 99, 1), (1, 1, 1.0, 98, 2), (2, 2, 1.0, 95, 3), (0, 3, 1.0, 10, 4), (1, 3, 1.0, 11, 5),
              (2, 3, 1.0, 12, 6)])
    s = pop_recent_scores(fd, 3)          # days >= 97
    assert s.argmax() == 1
    assert s[3] > s[0]                    # all-time count only breaks ties (< 1)
    assert s[1] - s[3] >= 1.0


def test_seq_is_chronological_and_right_aligned():
    fd = _fd([(0, 4, 1.0, 5, 2), (0, 2, 1.0, 5, 1), (0, 3, 1.0, 1, 9), (1, 0, 1.0, 3, 1)])
    s = fd.seq(4)
    assert s[0].tolist() == [0, 4, 3, 5]  # item+1, ordered by (day, review_id), most recent last
    assert s[1].tolist() == [0, 0, 0, 1]
    assert s[2].tolist() == [0, 0, 0, 0]
    assert fd.seq(2)[0].tolist() == [3, 5]


def test_knn_dense_matches_sparse_knn():
    rng = np.random.default_rng(4)
    x = l2_rows(sparse.csr_matrix(np.maximum(rng.normal(size=(30, 8)), 0).astype(np.float32)))
    a = item_knn(x.tocsr(), 5).toarray()
    b = knn_dense(np.asarray(x.todense(), np.float32), 5).toarray()
    assert np.allclose(np.sort(a, 1), np.sort(b, 1), atol=1e-5)


def test_recommend_and_eval_subset():
    es = gc.EvalSet(np.arange(5, dtype=np.int32), [np.array([0])] * 5, [np.array([1])] * 5)
    items = gc.recommend(lambda u: np.tile(np.arange(5, 0, -1, dtype=np.float32), (len(u), 1)), es, 3, batch=2)
    assert items.tolist() == [[1, 2, 3]] * 5
    assert gc.metrics_np(items, es.targets, [3], 5)["recall@3"] == 1.0
    assert len(es.subset(3).users) == 3


def test_topk_frame_maps_ids_and_drops_pad():
    from steam_rec.pipelines.modeling_v3 import _topk_frame

    items = np.array([[2, 0, -1], [1, -1, -1]], np.int32)
    df = _topk_frame(np.array([1, 0]), items, pd.Series([100, 101], index=[0, 1]),
                     pd.Series([730, 440, 570], index=[0, 1, 2]), "sasrec")
    assert df.to_dict("list") == {"user_id": [101, 101, 100], "app_id": [570, 730, 440], "rank": [1, 2, 1],
                                  "model": ["sasrec"] * 3}
    assert df["user_id"].dtype == np.int64 and df["app_id"].dtype == np.int32 and df["rank"].dtype == np.int16
    with pytest.raises(KeyError):          # an id missing from the map must fail, never be silently dropped
        _topk_frame(np.array([5]), items[:1], pd.Series([1], index=[0]), pd.Series([1, 2, 3]), "x")


def test_align_spark_rows_to_eval_users():
    from steam_rec.pipelines.modeling_v3 import _align

    out = _align(np.array([3, 7, 9], np.int32), [9, 3], [[4, 5], [1]], 3)
    assert out.tolist() == [[1, -1, -1], [-1, -1, -1], [4, 5, -1]]


def test_refit_topk_uses_trainval_and_test_mask(monkeypatch):
    from types import SimpleNamespace

    from steam_rec.pipelines import modeling_v3 as v3

    # item 1 is popular only in val (day 98-99): visible to the refit (train+val), item 4 in train only
    train = _fd([(0, 4, 1.0, 10, 1), (1, 4, 1.0, 11, 2)], cutoff=90)
    trainval = _fd([(0, 4, 1.0, 10, 1), (1, 4, 1.0, 11, 2), (0, 1, 1.0, 98, 3), (1, 1, 1.0, 98, 4),
                    (2, 1, 1.0, 99, 5)])
    es = gc.EvalSet(np.array([0, 2], np.int32), [np.array([4]), np.array([], np.int64)],
                    [np.array([1]), np.array([4])])
    data = SimpleNamespace(fit={"train": train, "trainval": trainval}, eval={"test": es}, n_items=5,
                           hooks=lambda m: {})
    ctx = SimpleNamespace(run_id="t", cfg=SimpleNamespace(eval=SimpleNamespace(k_values=[2])))
    monkeypatch.setitem(v3._DATA, "t", data)
    items, met, _ = v3._refit_topk(ctx, "pop_recent", {"params": {"days": 30}})
    assert items[:, 0].tolist() == [1, 1]           # recent (val) popularity wins after the refit
    assert 4 not in items[0].tolist()               # user 0 reviewed item 4 before t_test -> masked
    assert items[1].tolist()[:2] == [1, 4]
    assert met["recall@2"] == 1.0 and met["users"] == 2
