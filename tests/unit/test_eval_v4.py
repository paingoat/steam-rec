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
    c = {"sasrec": cand(False), "ease": cand(False), "two_tower": cand(True), "cb_ext": cand(True),
         "two_tower_cold": cand(True)}
    side = np.stack([rng.permutation(N_COLD) + N_ITEMS for _ in range(n)]).astype(np.int32)
    r_u = np.array([0.0, 0.5, 1.0])
    t = v4.tune_hybrids(c, sp, lambda base: {"new_hot30": side}, r_u)
    fams = {x["family"] for x in t["trials"]}
    assert fams == {"sasrec", "H1_rrf", "H2_slots", "H3_blend", "H5_adaptive", "H4_single"}
    assert {x["src"] for x in t["trials"] if x["family"] == "H2_slots"} == {"cb_ext", "two_tower", "two_tower_cold",
                                                                             "new_hot30"}
    assert all(x["warm"] >= 0.98 * t["ref_warm"] for x in t["best_per_family"].values())
    ok = [x for x in t["trials"] if x["warm"] >= 0.98 * t["ref_warm"]]
    assert t["selected"]["full"] == max(x["full"] for x in ok)           # the rule, over every family
    h1 = [x for x in t["trials"] if x["family"] == "H1_rrf"]
    if t["h1"]["w_ease"] or t["h1"]["w_tt"]:                              # H1 base chosen by val full
        best = max((x for x in h1 if x["warm"] >= 0.98 * t["ref_warm"]), key=lambda x: x["full"])
        assert (best["w_ease"], best["w_tt"]) == (t["h1"]["w_ease"], t["h1"]["w_tt"])
    base = v4.base_list(c, t["h1"])
    srcs = v4.model_sources(c) | {"new_hot30": side}
    for cfg in [t["selected"], *t["best_per_family"].values()]:
        assert v4.apply_hybrid(cfg, c, base, srcs, r_u).shape == (n, v4.K)


def _rrf_loop(lists, k=v4.K, k0=60.0):
    """v4.0 reference implementation (python loop)."""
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


def test_rrf_vectorised_matches_loop():
    rng = np.random.default_rng(11)
    a = np.stack([rng.permutation(60)[:50] for _ in range(300)]).astype(np.int32)
    b = np.stack([rng.permutation(60)[:50] for _ in range(300)]).astype(np.int32)
    c = np.stack([rng.permutation(80)[:50] for _ in range(300)]).astype(np.int32)
    a[5, 30:] = -1
    b[7] = -1
    for lists in ([(a, 1.0), (b, 0.25)], [(a, 1.0), (b, 0.5), (c, 0.25)], [(a, 1.0), (b, 0.0)], [(a, 1.0), (a, 1.0)]):
        assert (v4.rrf(lists) == _rrf_loop(lists)).all()
    assert (v4.rrf([(a, 1.0)]) == a[:, :v4.K]).all()


def test_adaptive_slots():
    base = np.array([[0, 1, 2, 3], [4, 5, 0, 1], [1, 2, 3, 4]])
    cold = np.array([[7, 8], [-1, -1], [9, -1]])
    assert (v4.adaptive_slots(base, cold, np.zeros(3), k=4) == base).all()
    assert v4.adaptive_slots(base, cold, np.array([1, 2, 2]), k=4).tolist() == [[0, 1, 2, 7], [4, 5, 0, 1],
                                                                                  [1, 2, 9, 4]]
    for m in (1, 2):
        assert (v4.adaptive_slots(base, cold, np.full(3, m), k=4) == v4.slots(base, cold, m, k=4)).all()


def test_new_hot_release_window_mask_and_dedup():
    # items 0..5; release proxy = first positive day
    daily = pd.DataFrame({"item_idx": [0, 1, 2, 3, 4, 5, 2, 3, 4, 5, 5],
                          "day": [10, 80, 85, 92, 95, 99, 98, 97, 96, 99, 120], "n": [50, 5, 1, 9, 4, 2, 3, 1, 1, 1, 99]})
    rel = v4.release_day(daily, 6)
    assert rel.tolist() == [10, 80, 85, 92, 95, 99]
    g = v4.new_hot_global(daily, cutoff=100, window=15, rel=rel)
    assert g.tolist() == [3, 4, 2, 5]                    # released in [85, 100); 0, 1 too old; day 120 unseen
    assert v4.new_hot_global(daily, cutoff=100, window=5, rel=rel).tolist() == [4, 5]
    masks = [np.array([3]), np.array([], np.int64)]
    base = np.array([[0, 4], [1, 0]])
    out = v4.personal_list(g, masks, base, m=3)
    assert out.tolist() == [[2, 5, -1], [3, 4, 2]]       # user 0: 3 in history, 4 already in the base list
    sh = v4.recent_share([np.array([0, 3]), np.array([], np.int64)], rel, cutoff=100, window=10)
    assert sh.tolist() == [0.5, 0.0]


def test_per_user_multi_k10_matches_metrics_np():
    rng = np.random.default_rng(4)
    items = np.stack([rng.permutation(40)[:20] for _ in range(60)]).astype(np.int32)
    targets = [rng.choice(40, rng.integers(0, 12), replace=False) for _ in range(60)]
    pu = bs.per_user_multi(items, targets, (10, 20))
    keep = [i for i, t in enumerate(targets) if len(t)]
    ref = metrics_np(items[keep], [targets[i] for i in keep], [10, 20], 40)
    for k in (10, 20):
        for m in ("recall", "ndcg"):
            assert pu[f"{m}@{k}"][keep].mean() == pytest.approx(ref[f"{m}@{k}"], abs=1e-6)
    assert (pu["ndcg@10"][[i for i in range(60) if i not in keep]] == 0).all()


def test_cb_emb_fit_ext_scores_cold_and_keeps_core():
    from scipy import sparse

    from steam_rec.models import cb_emb

    rng = np.random.default_rng(2)
    n_items, n_ext = 6, 9
    x_tag = sparse.csr_matrix(rng.random((n_ext, 4)).astype(np.float32))
    emb = rng.random((n_ext, 3)).astype(np.float32)
    inter = pd.DataFrame({"user_idx": [0, 0, 1], "item_idx": [0, 3, 5], "confidence": [1.0, 2.0, 1.0],
                          "day": [1, 1, 1], "review_id": [1, 2, 3]})
    fd = FitData(inter, 2, n_items, 10)
    params = {"w_tag": 1.0, "w_emb": 0.5, "neighbors": 3}
    s_ext = cb_emb.fit_ext(fd, params, {"x_tag": x_tag, "emb": emb})(np.array([0, 1]))
    assert s_ext.shape == (2, n_ext) and np.isfinite(s_ext[:, n_items:]).any()
    # without cold items the extended fit is the v3 fit
    core = {"x_tag": x_tag[:n_items], "emb": emb[:n_items]}
    a = cb_emb.fit(fd, params, dict(core))(np.array([0, 1]))
    b = cb_emb.fit_ext(fd, params, dict(core))(np.array([0, 1]))
    np.testing.assert_allclose(a, b)


def test_overnight_v4_keeps_v3_run_id(tmp_path):
    """VER=v4 reuses the v3 run id (lake restored from Drive) and never generates a new one."""
    import shutil
    import subprocess
    from pathlib import Path

    repo = Path(__file__).resolve().parents[2]
    (tmp_path / "scripts/colab").mkdir(parents=True)
    shutil.copy(repo / "scripts/colab/overnight.sh", tmp_path / "scripts/colab/overnight.sh")
    (tmp_path / ".colab.conf").write_text("COLAB_PROFILE=x\nCOLAB_SESS=s\nCOLAB_GPU=A100\nCU_CAP=1\n")
    (tmp_path / ".local/v3").mkdir(parents=True)
    (tmp_path / ".local/v3/run_id").write_text("RID-V3\n")
    (tmp_path / ".local/v3/smoke_run_id").write_text("SRID-V3\n")
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    env = {"PATH": "/usr/bin:/bin", "HOME": str(tmp_path), "VER": "v4", "PHASES": " "}
    for _ in range(2):
        r = subprocess.run(["bash", "scripts/colab/overnight.sh"], check=False, cwd=tmp_path, env=env, capture_output=True,
                           text=True, timeout=60)
        assert r.returncode == 0, r.stderr
        assert (tmp_path / ".local/v4/run_id").read_text().strip() == "RID-V3"
    assert (tmp_path / ".local/v3/run_id").read_text().strip() == "RID-V3"


# ------------------------------------------------------------------ end-to-end on a tiny synthetic lake (numpy only)
def _e2e(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from steam_rec.models import gpu_common as gc
    from steam_rec.pipelines import modeling_v3 as v3
    from steam_rec.pipelines.runner import Ctx
    from steam_rec.storage.store import LocalStore

    rng = np.random.default_rng(5)
    nu, ni, nc = 40, 8, 4
    ctx = Ctx(cfg=None, store=LocalStore(tmp_path), run_id="t")
    rows = [(u, int(i), 1.0, int(d), u * 100 + j) for u in range(nu)
            for j, (i, d) in enumerate(zip(rng.choice(ni, 4, replace=False), rng.integers(0, 120, 4), strict=True))]
    inter = pd.DataFrame(rows, columns=["user_idx", "item_idx", "confidence", "day", "review_id"])
    fd = lambda cut: FitData(inter[inter["day"] < cut].reset_index(drop=True), nu, ni, cut)

    def frame(users):
        return pd.DataFrame({
            "user_idx": users, "mask": [inter.loc[inter["user_idx"] == u, "item_idx"].tolist()[:1] for u in users],
            "t_warm": [[int(rng.integers(0, ni))] if u % 3 else [] for u in users],
            "t_cold": [[ni + int(rng.integers(0, nc))] if u % 2 else [] for u in users],
            "in_warm": [bool(u % 3) for u in users], "in_full": [True] * len(users),
            "in_cold": [bool(u % 2) for u in users]})
    split = {s: v4.Split(frame(list(range(nu))), ni) for s in ("val", "test")}
    es_test = gc.EvalSet(split["test"].users[split["test"].flags["warm"]],
                         [split["test"].masks[i] for i in np.flatnonzero(split["test"].flags["warm"])],
                         [split["test"].t_warm[i] for i in np.flatnonzero(split["test"].flags["warm"])])
    d3 = SimpleNamespace(fit={"train": fd(90), "trainval": fd(120)}, eval={"val": es_test, "test": es_test},
                         n_items=ni, hooks=lambda m: {})
    monkeypatch.setitem(v3._DATA, "t", d3)
    d = v4.V4Data.__new__(v4.V4Data)
    d.ctx, d.d3, d.n_items, d.n_ext = ctx, d3, ni, ni + nc
    d.meta = {"n_items": ni, "n_ext": ni + nc, "t_val": "2020-01-01", "t_test": "2020-02-01",
              **{f"test_{v}_users": int(split["test"].flags[v].sum()) for v in ("warm", "full", "cold")},
              "test_warm_targets": 1, "test_cold_targets": 1, "test_dropped_unavailable": 0}
    d.items = pd.DataFrame({"item_idx": range(ni + nc), "tags": [["a"] if i % 2 else ["b"] for i in range(ni + nc)],
                            "genres": [None] * (ni + nc)})
    d.new = np.array([True, False, True, False])
    d.unavail = {"val": np.array([3]), "test": np.array([], np.int64)}
    d.split, d._emb = split, rng.random((ni + nc, 3)).astype(np.float32)
    d.cut = {"val": 90, "test": 120}
    monkeypatch.setitem(v4._DATA, "t", d)
    daily = pd.DataFrame({"item_idx": rng.integers(0, ni + nc, 200), "day": rng.integers(0, 120, 200), "n": 1})
    p = gc.lake_path(ctx, ctx.art(v4.NS, "inputs", "daily"))
    p.mkdir(parents=True)
    daily.to_parquet(p / "part-0.parquet")
    for m, params in (("ease", {"lam": 10.0}), ("pop_recent", {"days": 30}),
                      ("cb_emb", {"w_tag": 1.0, "w_emb": 0.5, "neighbors": 3})):
        ctx.put_json(ctx.art("v3", "selection", f"{m}.json"), {"params": params, "key": "k", "extra": {}})
    monkeypatch.setattr(v4, "REF", "ease")
    monkeypatch.setattr(v4, "V4_MODELS", ["ease", "cb_ext", "pop_recent_ext", "pop_recent", "cb_emb_ext"])
    return ctx, d, es_test


def test_e2e_fit_rescore_report(tmp_path, monkeypatch):
    from steam_rec.pipelines import modeling_v3 as v3

    ctx, d, es = _e2e(tmp_path, monkeypatch)
    for m in ("ease", "cb_ext", "pop_recent_ext", "pop_recent", "cb_emb_ext"):
        res = v4.run_v4_fit(ctx, m)
        assert set(res) == {"A", "B"}
    for proto, splits in (("A", ("val", "test")), ("B", ("test",))):
        for s in splits:
            c = v4.load_cand(ctx, v4._cand_key(ctx, "cb_ext", proto, s))
            assert (c["c_items"][c["c_items"] >= 0] >= d.n_items).all()
            if s == "val":
                assert (d.n_items + 3) not in c["c_items"]        # unavailable at the val cut-off
    assert "c_items" not in v4.load_cand(ctx, v4._cand_key(ctx, "ease", "A", "test"))
    # resume: a second call must not refit
    assert v4.run_v4_fit(ctx, "ease")["A"] == ctx.get_json(ctx.art(v4.NS, "fit", "ease_A.json"))["test"]

    # rescore gate: v3 top-K written from the same model must reproduce its v3 test A exactly
    from steam_rec.models import pop_recent
    from steam_rec.models.gpu_common import metrics_np, recommend

    top = recommend(pop_recent.fit(d.d3.fit["train"], {"days": 30}), es, 20)
    v3.put_npy(ctx.store, ctx.art("v3", "topk", "pop_recent_k_testA.npy"), top)
    ctx.put_json(ctx.art("v3", "test", "pop_recent.json"), {"A": metrics_np(top, es.targets, [20], d.n_items)})
    monkeypatch.setattr(v3, "GPU_MODELS", ["pop_recent"])
    gate = v4.run_v4_rescore(ctx)
    assert gate["all_match_v3"] and gate["missing_in_v4"] == 0 and gate["warm_targets_equal"] == 1.0

    out = v4.run_v4_report(ctx)
    assert "ease" in out["systems"] and any(s.startswith("★ v4.1") for s in out["systems"])
    assert "★ v4.0 = H1(sasrec+0.25·ease)" in out["systems"] and "cb_emb_ext" in out["systems"]
    md = ctx.store.get_text(ctx.art(v4.NS, "report", "benchmark_v4.md"))
    assert "Protocol B" in md and "cold-new" in md and "coverage" in md and "New releases" in md
    hv = ctx.get_json(ctx.art(v4.NS, "hybrid_val.json"))
    assert {"new_hot30", "new_hot60", "new_hot90", "cb_emb_ext"} <= set(hv["sources"])
    met = ctx.get_json(ctx.art(v4.NS, "report", "metrics.json"))
    r = met["A"]["ease"]
    assert r["cold_ndcg@20"]["mean"] == 0.0                     # CF never recommends cold items
    assert r["cold_exposure"] == 0.0 and "full_ndcg@10" in r and "warm_ndcg@20_vs_ease" not in r
    assert "full_ndcg@20_vs_ease" in met["A"]["cb_ext"] and 0 < r["catalog_coverage"] <= 1
    assert "diag" in met and met["diag"]["test"]["users"] > 0
    assert met["A"]["cb_ext"]["cold_exposure"] > 0
    ci = met["A"]["pop_recent_ext"]["full_ndcg@20"]
    assert ci["lo"] <= ci["mean"] <= ci["hi"]


def test_targets_stage_spark(spark, tmp_path):
    """v4-targets on a hand-made lake: cold index, availability, new/tail, views, masks."""
    from datetime import date
    from types import SimpleNamespace

    from steam_rec.pipelines.runner import Ctx
    from steam_rec.storage.store import LocalStore

    cfg = SimpleNamespace(split=SimpleNamespace(t_val="2022-09-01", t_test="2022-11-01"),
                          eval=SimpleNamespace(max_eval_users=100), scale=SimpleNamespace(sample_seed=42),
                          dataset=SimpleNamespace(version=28))
    ctx = Ctx(cfg=cfg, store=LocalStore(tmp_path), run_id="t", _spark=spark)
    D = date.fromisoformat
    spark.createDataFrame([(i, 100 + i) for i in range(4)], "item_idx int, app_id int").write.parquet(
        ctx.uri(ctx.gold("id_map_items")))
    spark.createDataFrame([(0, 1), (1, 2), (2, 3)], "user_idx int, user_id long").write.parquet(
        ctx.uri(ctx.gold("id_map_users")))
    cat = [(a, D("2020-01-01"), f"g{a}", ["rpg"], "d") for a in (100, 101, 102, 103)]
    cat += [(200, D("2020-01-01"), "tail", ["rpg"], "d"), (201, D("2022-10-15"), "new", ["fps"], "d"),
            (202, D("2023-01-01"), "future", ["fps"], "d")]
    spark.createDataFrame(cat, "app_id int, date_release date, title string, tags array<string>, description string"
                          ).write.parquet(ctx.uri(ctx.silver("game_catalog")))
    recs = [(1, 100, D("2022-08-01"), True), (1, 200, D("2022-05-01"), True), (1, 101, D("2022-11-05"), True),
            (1, 201, D("2022-11-10"), True), (1, 202, D("2023-02-01"), True), (1, 103, D("2022-11-06"), False),
            (2, 102, D("2022-09-10"), True), (2, 201, D("2022-10-20"), True), (2, 200, D("2022-12-01"), True),
            (3, 100, D("2022-11-02"), True), (4, 101, D("2022-11-03"), True)]
    spark.createDataFrame(recs, "user_id long, app_id int, date date, is_recommended boolean").write.parquet(
        ctx.uri(ctx.silver("recommendations")))

    st = v4.run_v4_targets(ctx)
    assert st["n_items"] == 4 and st["n_ext"] == 6               # 202 released after t_test: not a candidate
    items = gc_read(ctx, ctx.art(v4.NS, "inputs", "items")).set_index("app_id")
    assert items.loc[200, "item_idx"] == 4 and items.loc[201, "item_idx"] == 5
    assert not items.loc[200, "new"] and items.loc[201, "new"]  # 200 had a train positive -> tail
    assert st["val_dropped_unavailable"] == 1                    # 201 released after t_val
    ev = gc_read(ctx, ctx.art(v4.NS, "inputs", "eval_test")).set_index("user_idx")
    assert list(ev.loc[0, "t_warm"]) == [1] and list(ev.loc[0, "t_cold"]) == [5]
    assert list(ev.loc[1, "t_warm"]) == [] and list(ev.loc[1, "t_cold"]) == [4]
    assert sorted(ev.loc[0, "mask"]) == [0, 4]                   # cold tail item reviewed in train is masked
    assert ev["in_warm"].to_dict() == {0: True, 1: False, 2: True}
    assert ev["in_cold"].to_dict() == {0: True, 1: True, 2: False}
    assert ev["in_full"].all()
    val = gc_read(ctx, ctx.art(v4.NS, "inputs", "eval_val")).set_index("user_idx")
    assert list(val.index) == [1] and list(val.loc[1, "t_warm"]) == [2] and list(val.loc[1, "t_cold"]) == []


def gc_read(ctx, key):
    from steam_rec.models.gpu_common import read_parquet

    return read_parquet(ctx, key)


# ------------------------------------------------------------------ v4-stream (Kafka export of the v4.1 systems)
def _stream_lake(spark, tmp_path, monkeypatch):
    from types import SimpleNamespace

    from steam_rec.pipelines.runner import Ctx
    from steam_rec.storage.store import LocalStore

    cfg = SimpleNamespace(split=SimpleNamespace(t_val="2022-09-01", t_test="2022-11-01"),
                          dataset=SimpleNamespace(version=28))
    ctx = Ctx(cfg=cfg, store=LocalStore(tmp_path), run_id="t", _spark=spark)
    rng = np.random.default_rng(3)
    nu, ni, nc = 6, 30, 4
    cut = v4._day("2022-11-01")
    sp = v4.Split(pd.DataFrame({
        "user_idx": range(nu), "mask": [[u] for u in range(nu)],
        "t_warm": [[10 + u] for u in range(nu)], "t_cold": [[ni + 1] if u in (0, 1, 4, 5) else [] for u in range(nu)],
        "in_warm": [u < 5 for u in range(nu)], "in_full": [u < 4 for u in range(nu)],
        "in_cold": [u in (0, 1, 4, 5) for u in range(nu)]}), ni)

    def ranked(u, pool, width):
        items = rng.permutation([i for i in pool if i != u])[:width]
        return items, np.linspace(1.0, 0.1, width)

    def cand(cold: bool) -> dict:
        w = [ranked(u, range(ni), 25) for u in range(nu)]
        out = {"w_items": np.array([x[0] for x in w], np.int32), "w_scores": np.array([x[1] for x in w], np.float32)}
        if cold:
            c = [ranked(-1, range(ni, ni + nc), nc) for _ in range(nu)]
            out |= {"c_items": np.array([x[0] for x in c], np.int32),
                    "c_scores": np.array([x[1] + 0.5 for x in c], np.float32)}
        return out

    for m, cold in (("sasrec", False), ("ease", False), ("pop_recent_ext", True)):
        v4.save_cand(ctx, v4._cand_key(ctx, m, "B", "test"), cand(cold))
    # new releases: cold item ni+1 (10 days before t_test, 50 positives) and indexed item 29 (5 days, 5 positives)
    daily = pd.DataFrame({"item_idx": [*range(ni + nc), ni + 1, 29], "day": [cut - 400] * (ni + nc) + [cut - 10, cut - 5],
                          "n": [1] * (ni + nc) + [50, 5]})
    daily = daily[~daily["item_idx"].isin([ni + 1, 29]) | (daily["day"] > cut - 400)]
    d = v4.V4Data.__new__(v4.V4Data)
    d.ctx, d.n_items, d.n_ext, d.meta = ctx, ni, ni + nc, {"n_items": ni, "n_ext": ni + nc}
    d.items = pd.DataFrame({"item_idx": range(ni + nc), "app_id": [500 + i for i in range(ni + nc)]})
    d.split, d.cut, d._daily = {"test": sp}, {"val": cut - 61, "test": cut}, daily
    monkeypatch.setitem(v4._DATA, "t", d)
    spark.createDataFrame([(u, 1000 + u) for u in range(nu)], "user_idx int, user_id long").write.parquet(
        ctx.uri(ctx.gold("id_map_users")))
    spark.createDataFrame([(500 + i, f"g{i}", 4.0, 0.9, 9.99, ["rpg"]) for i in range(ni + nc)],
                          "app_id int, title string, rating double, positive_ratio double, price_final double, "
                          "tags array<string>").write.parquet(ctx.uri(ctx.silver("game_catalog")))
    spark.createDataFrame([(i, 500 + i, i >= ni) for i in range(ni + nc)], "item_idx int, app_id int, cold boolean"
                          ).write.parquet(ctx.uri(ctx.art(v4.NS, "inputs", "items")))
    glob = v4.new_hot_global(daily, cut, v4.NEW_HOT_DAYS, d.rel())
    tops = v4.stream_systems(v4._cands(ctx, "B", "test"),
                             lambda base: {v4.NEW_HOT_SLOT["src"]: v4.personal_list(glob, sp.masks, base)})
    report = {v4.STREAM_GATE[m]: {f"{v}_ndcg@20": {"mean": round(v4._view_ndcg(t, sp, v), 6)} for v in ("warm", "full")}
              for m, t in tops.items()}
    return ctx, d, glob, report


def test_stream_v4_bundle(spark, tmp_path, monkeypatch):
    import pyarrow.parquet as pq

    from steam_rec.models.gpu_common import lake_path

    ctx, d, glob, report = _stream_lake(spark, tmp_path, monkeypatch)
    assert list(glob) == [d.n_items + 1, 29]                     # new releases only, by recent positives
    ctx.put_json(ctx.art(v4.NS, "report", "metrics.json"), {"B": report})
    out = v4.run_v4_stream(ctx)
    assert all(out["gate"].values()) and set(out["models"]) == set(v4.STREAM_V4)
    root = lake_path(ctx, ctx.art("stream_v4"))
    t = pq.read_table(root / "topk_stream.parquet").to_pandas()
    assert sorted(t["user_id"].unique()) == [1000, 1001, 1002, 1003]   # the users of the full view only
    for (m, u), g in t.groupby(["model", "user_id"]):
        assert sorted(g["rank"]) == list(range(1, 21)) and g["app_id"].is_unique, (m, u)
        assert 500 + (u - 1000) not in set(g["app_id"])            # history is masked
    h1, nh = (t[t["model"] == m].sort_values(["user_id", "rank"]) for m in ("h1", "h1_new_hot"))
    same = h1["app_id"].to_numpy() == nh["app_id"].to_numpy()
    assert (h1["rank"].to_numpy()[~same] == 20).all()            # only the last slot changes
    assert set(nh.loc[nh["rank"] == 20, "app_id"]) <= {500 + d.n_items + 1, 529} | set(h1.loc[h1["rank"] == 20, "app_id"])
    assert (nh["app_id"] == 500 + d.n_items + 1).any()             # the cold new release is served, as its app_id
    assert (t.loc[t["model"].isin(["sasrec", "ease", "h1"]), "app_id"] < 500 + d.n_items).all()
    cat = pq.read_table(root / "catalog.parquet").to_pandas().set_index("app_id")
    assert len(cat) == d.n_ext and not cat.loc[500 + d.n_items, "indexed"] and cat.loc[500, "indexed"]
    man = ctx.get_json(ctx.art("stream_v4", "stream_manifest.json"))
    assert man["version"] == "v4.1" and set(man["models"]) == set(v4.STREAM_V4)
    assert man["models"]["pop_recent_ext"]["cold_share"] > 0 == man["models"]["sasrec"]["cold_share"]
    assert man["files"]["topk_stream.parquet"]["bytes"] == (root / "topk_stream.parquet").stat().st_size


def test_stream_v4_gate_fails_on_mismatch(spark, tmp_path, monkeypatch):
    ctx, _, _, report = _stream_lake(spark, tmp_path, monkeypatch)
    report[v4.STREAM_GATE["h1"]]["full_ndcg@20"]["mean"] += 0.01
    ctx.put_json(ctx.art(v4.NS, "report", "metrics.json"), {"B": report})
    with pytest.raises(RuntimeError, match="do not reproduce"):
        v4.run_v4_stream(ctx)
