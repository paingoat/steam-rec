"""v4: extended-space candidates, views, hybrids, bootstrap CIs, content / popularity models over cold items."""

import numpy as np
import pandas as pd
import pytest

from steam_rec.evaluation import bootstrap as bs
from steam_rec.models import cb_ext, pop_recent
from steam_rec.models.gpu_common import FitData, metrics_np
from steam_rec.pipelines import eval_v4 as v4

N_ITEMS, N_COLD = 6, 4


def _split():
    df = pd.DataFrame({
        "user_idx": [2, 0, 1],
        "mask": [[0], [1, 6], None],
        "t_warm": [[3], [2, 4], []],
        "t_cold": [[], [7], [8, 9]],
        "in_warm": [True, True, False], "in_full": [True, True, True], "in_cold": [False, True, True]})
    return v4.Split(df, N_ITEMS)


def test_split_views():
    sp = _split()
    assert sp.users.tolist() == [0, 1, 2]
    rows, tg = sp.view("warm")
    assert rows.tolist() == [0, 2] and [t.tolist() for t in tg] == [[2, 4], [3]]
    rows, tg = sp.view("full")
    assert [t.tolist() for t in tg] == [[2, 4, 7], [8, 9], [3]]
    new = np.array([False, True, False, True])          # cold items 6..9
    rows, tg = sp.view("cold_new", new)
    assert rows.tolist() == [0, 1] and [t.tolist() for t in tg] == [[7], [9]]
    rows, tg = sp.view("cold_tail", new)
    assert rows.tolist() == [1] and [t.tolist() for t in tg] == [[8]]


def test_candidates_mask_unavailable_and_cf_never_cold():
    sp = _split()
    scores = np.tile(np.arange(N_ITEMS + N_COLD, dtype=np.float32), (3, 1))
    c = v4.candidates(lambda u: scores[: len(u)], sp, N_ITEMS, unavail=np.array([3]))   # cold item 9 unavailable
    assert c["w_items"][0, :5].tolist() == [5, 4, 3, 2, 0]          # user 0 masks item 1
    assert c["w_items"][0, 5:].tolist() == [-1] * (v4.LW - 5)
    assert c["c_items"][0, :3].tolist() == [8, 7, -1]               # 9 unavailable, 6 masked
    assert c["c_items"][1, :3].tolist() == [8, 7, 6]
    cf = v4.candidates(lambda u: scores[: len(u), :N_ITEMS], sp, N_ITEMS, unavail=np.array([3]))
    assert "c_items" not in cf
    assert (v4.own_top(cf) < N_ITEMS).all()


def test_own_top_merges_by_score():
    c = {"w_items": np.array([[0, 1]]), "w_scores": np.array([[0.9, 0.1]], np.float32),
         "c_items": np.array([[7, -1]]), "c_scores": np.array([[0.5, -np.inf]], np.float32)}
    assert v4.own_top(c, 3).tolist() == [[0, 7, 1]]


def test_slots_blend_rrf():
    base = np.array([[0, 1, 2, 3], [4, 5, 0, 1]])
    cold = np.array([[7, 8], [-1, -1]])
    assert v4.slots(base, cold, 2, k=4).tolist() == [[0, 1, 7, 8], [4, 5, 0, 1]]
    assert v4.slots(base, cold, 0, k=4).tolist() == base.tolist()
    b = v4.blend(base, cold, 1.0, k=4)                 # equal weight: interleave by rank, base first on ties
    assert b[0].tolist() == [0, 7, 1, 8]
    assert v4.blend(base, cold, 0.01, k=4)[0].tolist() == [0, 1, 2, 3]
    f = v4.rrf([(np.array([[0, 1, 2]]), 1.0), (np.array([[2, 0, 5]]), 1.0)], k=3)
    assert f[0].tolist() == [0, 2, 1]


def test_per_user_matches_metrics_np():
    rng = np.random.default_rng(0)
    items = np.stack([rng.permutation(30)[:20] for _ in range(50)]).astype(np.int32)
    items[3, 15:] = -1
    targets = [rng.choice(30, rng.integers(1, 6), replace=False) for _ in range(50)]
    ref = metrics_np(items, targets, [20], 30)
    pu = bs.per_user(items, targets, 20)
    assert pu["recall@20"].mean() == pytest.approx(ref["recall@20"], abs=1e-6)
    assert pu["ndcg@20"].mean() == pytest.approx(ref["ndcg@20"], abs=1e-6)


def test_bootstrap_ci_and_paired():
    v = np.random.default_rng(1).random(5000)
    w = bs.weights(len(v), 400)
    c = bs.ci(v, w)
    assert c["lo"] < v.mean() < c["hi"] and c["hi"] - c["lo"] < 0.04
    p = bs.paired(v, v, w)
    assert p["diff"] == 0 and p["lo"] == 0 and p["hi"] == 0
    p = bs.paired(v + 0.1, v, w)
    assert p["lo"] > 0.09 and p["p_le0"] == 0


def test_cb_ext_scores_cold_items_from_content():
    tags = [["rpg"], ["rpg"], ["racing"], ["rpg"], ["racing"]]     # 3 indexed + 2 cold
    z = cb_ext.item_matrix(cb_ext.tag_tfidf(tags), np.zeros((5, 2), np.float32), 1.0, 0.5)
    inter = pd.DataFrame({"user_idx": [0, 1], "item_idx": [0, 2], "confidence": [1.0, 1.0], "day": [1, 1],
                          "review_id": [1, 2]})
    s = cb_ext.fit(FitData(inter, 3, 3, 10), {}, {"z": z})(np.array([0, 1, 2]))
    assert s.shape == (3, 5)
    assert s[0, 3] > s[0, 4] and s[1, 4] > s[1, 3]          # rpg fan -> cold rpg, racing fan -> cold racing
    assert np.isneginf(s[2]).all()                           # no history -> nothing


def test_pop_recent_ext_window():
    daily = pd.DataFrame({"item_idx": [0, 4, 4, 1], "day": [5, 95, 98, 120], "n": [10, 3, 4, 100]})
    s = pop_recent.scores_ext(daily, cutoff_day=100, days=30, n_ext=5)
    assert s.argmax() == 4 and s[1] == 0                      # day 120 is after the cut-off
    assert s[0] < 1                                           # old item: tie-break only


def test_tune_hybrids_runs_and_respects_rule():
    rng = np.random.default_rng(3)
    sp = _split()
    n = len(sp.users)

    def cand(cold: bool):
        c = {"w_items": np.stack([rng.permutation(N_ITEMS) for _ in range(n)]).astype(np.int32),
             "w_scores": np.sort(rng.random((n, N_ITEMS)).astype(np.float32))[:, ::-1]}
        if cold:
            c |= {"c_items": np.stack([rng.permutation(N_COLD) + N_ITEMS for _ in range(n)]).astype(np.int32),
                  "c_scores": np.sort(rng.random((n, N_COLD)).astype(np.float32))[:, ::-1]}
        return c
    c = {"sasrec": cand(False), "ease": cand(False), "cb_ext": cand(True)}
    t = v4.tune_hybrids(c, sp)
    assert t["selected"]["family"] in ("sasrec", "H1_rrf", "H2_slots", "H3_blend")
    assert all(x["warm"] >= 0.98 * t["ref_warm"] for x in t["best_per_family"].values())
    top = v4.apply_hybrid(t["selected"], c, v4.base_list(c, t["h1"]["w_ease"]))
    assert top.shape == (n, v4.K)
