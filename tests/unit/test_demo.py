"""Demo serving: fallback paths must not recommend games the user already reviewed."""

import pytest


def test_unknown_user_fallback_masks_history(demo):
    res = demo.for_user(999, exclude_app_ids=[100, 102])
    assert res["mode"] == "fallback:popularity (history-masked)"
    assert [r["app_id"] for r in res["items"]] == [101, 103, 104]


def test_unknown_user_without_history_gets_global_popularity(demo):
    res = demo.for_user(999)
    assert res["mode"] == "fallback:popularity (no history)"
    assert [r["app_id"] for r in res["items"]] == [100, 101, 102]


def test_known_user_backfill_respects_exclude(demo):
    res = demo.for_user(7, "als", exclude_app_ids=[101, 102])
    assert [r["app_id"] for r in res["items"]] == [100, 103, 104]
    assert [r["source"] for r in res["items"]] == ["als", "popularity-backfill", "popularity-backfill"]


def test_without_replay_v2_models_stay_default(demo):
    assert demo.default_model == "als" and demo.stream_run_id is None
    assert demo.for_user(7)["mode"] == "precomputed:als"


def test_v41_default_is_h1_in_rank_order(demo_v41):
    assert demo_v41.models[0] == demo_v41.default_model == "h1"
    res = demo_v41.for_user(7)
    assert res["mode"] == "precomputed:h1" and res["run_id"] == "v41-test"
    assert [r["app_id"] for r in res["items"]] == [103, 102, 101]
    assert all(r["score"] is None and r["indexed"] for r in res["items"])


def test_v41_cold_game_comes_from_extended_catalog(demo_v41):
    items = demo_v41.for_user(7, "pop_recent_ext")["items"]
    assert items[0]["app_id"] == 900 and items[0]["title"] == "g900" and items[0]["indexed"] is False
    assert demo_v41.games.loc[900, "pop"] == 0.0 and demo_v41.games.loc[100, "pop"] == 6.0


def test_v41_exclude_backfills_from_pop_recent_ext(demo_v41):
    res = demo_v41.for_user(7, "h1", exclude_app_ids=[102])
    assert [r["app_id"] for r in res["items"]] == [103, 101, 900]
    assert [r["source"] for r in res["items"]] == ["h1", "h1", "pop_recent_ext-backfill"]


def test_v41_unknown_user_falls_back_to_popularity(demo_v41):
    res = demo_v41.for_user(999, exclude_app_ids=[100])
    assert res["mode"] == "fallback:popularity (history-masked)"
    assert [r["app_id"] for r in res["items"]] == [101, 102, 103]


def test_v41_keeps_legacy_v2_models(demo_v41):
    assert demo_v41._topk_v2 is None  # legacy top-K is read on first use only
    res = demo_v41.for_user(7, "als")
    assert res["mode"] == "precomputed:als" and [r["app_id"] for r in res["items"]][:2] == [100, 101]


def test_unknown_model_is_rejected(demo_v41):
    with pytest.raises(ValueError, match="unknown model"):
        demo_v41.for_user(7, "two_tower")
