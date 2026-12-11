"""verify_stream.py (reference hit-rates, owner side) and the dashboard's model set, for v3 and v4.1 exports."""

import datetime as dt
import importlib.util
from pathlib import Path

import pyarrow as pa
import pytest

ROOT = Path(__file__).resolve().parents[2]
_spec = importlib.util.spec_from_file_location("verify_stream", ROOT / "scripts/demo/verify_stream.py")
vs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(vs)


def _topk(rows):
    return pa.table({"user_id": pa.array([r[1] for r in rows], pa.int64()),
                     "app_id": pa.array([r[2] for r in rows], pa.int32()),
                     "model": [r[0] for r in rows]})


def test_hit_rates_counts_cold_hits():
    t = _topk([("h1", 1, 10), ("h1", 1, 11), ("h1_new_hot", 1, 10), ("h1_new_hot", 1, 99)])
    replay = pa.table({"user_id": pa.array([1, 1, 1, 2], pa.int64()), "app_id": pa.array([10, 99, 12, 10], pa.int32()),
                       "is_recommended": [True, True, True, True],
                       "date": [dt.date(2022, 11, 2), dt.date(2022, 11, 3), dt.date(2022, 11, 8), dt.date(2022, 11, 2)]})
    out = vs.hit_rates(t, replay, cold_ids=pa.array([99], pa.int32()))["models"]
    assert (out["h1"]["hits"], out["h1"]["cold_hits"]) == (1, 0)
    assert (out["h1_new_hot"]["hits"], out["h1_new_hot"]["cold_hits"], out["h1_new_hot"]["cold_rows"]) == (2, 1, 1)
    assert out["h1"]["covered_positive_rows"] == 3                 # user 2 has no top-K: not counted
    assert [w["week"] for w in out["h1"]["weekly"]] == ["2022-10-31", "2022-11-07"]
    assert "cold_hits" not in vs.hit_rates(t, replay)["models"]["h1"]   # v3 exports: no catalog split


def test_sanity_without_als():
    assert vs.sanity({"sasrec": 0.18, "ease": 0.14, "als": 0.11, "pop_recent": 0.11}) is None
    v41 = {"sasrec": 0.18, "ease": 0.14, "pop_recent_ext": 0.19, "h1": 0.185, "h1_new_hot": 0.19}
    assert vs.sanity(v41) is None                                   # pop_recent_ext may beat sasrec (cold games)
    assert vs.sanity({**v41, "h1": 0.13}) == "h1 <= ease on the replay"
    assert vs.sanity({**v41, "ease": 0.0}) == "a model has zero hit-rate"


def test_dashboard_model_colors_follow_the_model():
    pytest.importorskip("streamlit")
    from streaming import dashboard as db

    v41 = db.model_order(["h1_new_hot", "pop_recent_ext", "h1", "ease", "sasrec"])
    assert v41 == ["sasrec", "ease", "h1", "pop_recent_ext", "h1_new_hot"]
    assert db.model_order(["pop_recent", "als", "sasrec", "ease"]) == ["sasrec", "ease", "als", "pop_recent"]
    full = dict(zip(v41, db.model_scale(v41).range, strict=True))
    part = dict(zip(["h1", "h1_new_hot"], db.model_scale(["h1", "h1_new_hot"]).range, strict=True))
    assert part == {m: full[m] for m in part}                       # a filter never repaints the survivors
    assert db.model_scale(["sasrec", "mystery"]).range[1] == db.OTHER
