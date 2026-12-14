"""Web backend adapter (web/backend/main.py) over the fake demo lake. Needs the 'web' group:
uv run --group web pytest tests/unit/test_web_backend.py"""

import importlib.util
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")
from fastapi.testclient import TestClient

MAIN = Path(__file__).resolve().parents[2] / "web" / "backend" / "main.py"


@pytest.fixture
def client(demo_v41, monkeypatch):
    spec = importlib.util.spec_from_file_location("web_backend_main", MAIN)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    monkeypatch.setattr(m, "K", 2)  # demo fixture has k=3 = K+1
    monkeypatch.setattr(m, "K_USER", 3)
    m.init(demo_v41)
    return TestClient(m.app)  # no `with`: lifespan (real lake) is not run


def test_tags_hide_genre_and_category_tokens(client):
    assert client.get("/api/tags").json() == ["a"]
    assert client.get("/api/genres").json() == ["g_action"]


def test_health_has_known_sample(client):
    h = client.get("/api/health").json()
    assert h["known_sample"] == [7] and h["users"] == 1
    assert h["default_model"] == "h1" and h["run_id"] == "v41-test" and h["games"] == 7


def test_unknown_user_fallback_respects_exclude(client):
    res = client.get("/api/recommend/999", params={"exclude": [100, 102]}).json()
    assert res["mode"] == "fallback:popularity (history-masked)"
    assert [r["app_id"] for r in res["items"]] == [101, 103, 104]
    assert [r["rank"] for r in res["items"]] == [1, 2, 3]


def test_known_user_precomputed_defaults_to_h1(client):
    res = client.get("/api/recommend/7").json()
    assert res["mode"] == "precomputed:h1"
    assert [r["app_id"] for r in res["items"]] == [103, 102, 101]  # K_USER items, not K
    assert res["items"][0]["score"] is None and res["items"][0]["price_final"] == 0.0


def test_new_hot_cold_game_has_a_game_page(client):
    items = client.get("/api/recommend/7", params={"model": "h1_new_hot"}).json()["items"]
    assert items[-1]["app_id"] == 900 and items[-1]["indexed"] is False
    g = client.get("/api/games/900").json()
    assert g["title"] == "g900" and g["indexed"] is False
    assert client.get("/api/games", params={"q": "g90"}).json()[0]["app_id"] == 900


def test_legacy_v2_models_are_not_exposed(client):
    r = client.get("/api/recommend/7", params={"model": "als"})
    assert r.status_code == 404 and "h1" in r.json()["detail"]["models"]


def test_genre_token_works_as_cold_start_tag(client):
    res = client.get("/api/recommend/tags", params={"tags": ["g_action"]}).json()
    assert res["mode"] == "cold-start:tags"
    assert {r["app_id"] for r in res["items"]} <= {100, 101, 102}


def test_game_404_and_similar_drops_itself(client):
    assert client.get("/api/games/9999").status_code == 404
    res = client.get("/api/games/100/similar").json()
    assert 100 not in [r["app_id"] for r in res["items"]] and len(res["items"]) == 2


# ------------------------------------------------------------------ serving bundle v4.1 (dynamic models)
@pytest.fixture
def sclient(tmp_path, monkeypatch):
    from test_serving_bundle import write_bundle

    from steam_rec.serving.bundle import ServingDemo

    spec = importlib.util.spec_from_file_location("web_backend_main_srv", MAIN)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    monkeypatch.setattr(m, "K", 2)
    monkeypatch.setattr(m, "K_USER", 3)
    m.init(ServingDemo(write_bundle(tmp_path / "srv"), k=3))
    return TestClient(m.app)


def test_models_endpoint_lists_the_manifest(sclient):
    r = sclient.get("/api/models").json()
    assert r["default"] == "h1" and r["models"][0]["name"] == "h1" and r["models"][0]["default"]
    names = [x["name"] for x in r["models"]]
    assert set(names) == {"h1", "h1_new_hot", "sasrec", "pop_recent_ext", "als_spark"}
    als = next(x for x in r["models"] if x["name"] == "als_spark")
    assert als["group"] == "legacy" and als["label"] == "ALS_SPARK"


def test_any_manifest_model_is_served(sclient):
    res = sclient.get("/api/recommend/7", params={"model": "als_spark"}).json()
    assert res["mode"] == "precomputed:als_spark" and [r["app_id"] for r in res["items"]] == [100, 101, 900]
    assert sclient.get("/api/recommend/7").json()["mode"] == "precomputed:h1"
    assert sclient.get("/api/recommend/7", params={"model": "nope"}).status_code == 404
    h = sclient.get("/api/health").json()
    assert h["version"] == "v4.1" and set(h["topk_cached"]) >= {"als_spark", "h1"}


def test_bundle_tags_genres_and_cold_similar(sclient):
    assert sclient.get("/api/tags").json() == ["a"] and sclient.get("/api/genres").json() == ["g_action"]
    res = sclient.get("/api/recommend/tags", params={"tags": ["g_action"]}).json()
    assert 900 in [r["app_id"] for r in res["items"]]          # tag lists can include new releases
    res = sclient.get("/api/games/101/similar").json()
    assert 101 not in [r["app_id"] for r in res["items"]] and len(res["items"]) == 2


def test_event_reranks_and_removes_played_game(sclient):
    assert sclient.get("/api/recommend/7").json()["items"][0]["app_id"] == 103
    r = sclient.post("/api/events", json={"user_id": 7, "app_id": 900}).json()   # no Kafka: kept in memory
    assert r["via"] == "memory" and r["event"]["title"] == "g900"
    res = sclient.get("/api/recommend/7").json()
    assert [i["app_id"] for i in res["items"]] == [101, 103, 102]           # 101 shares the tag of 900
    assert res["items"][0]["prev_rank"] == 3 and res["rerank"]["moved"] == 3
    assert res["rerank"]["events"][0]["app_id"] == 900 and res["rerank"]["removed"] == []
    sclient.post("/api/events", json={"user_id": 7, "app_id": 102})
    res = sclient.get("/api/recommend/7").json()
    assert 102 not in [i["app_id"] for i in res["items"]] and res["rerank"]["removed"] == [102]
    assert len(res["items"]) == 3                                            # backfilled
    frozen = sclient.get("/api/recommend/7", params={"rerank": False}).json()
    assert [i["app_id"] for i in frozen["items"]] == [103, 102, 101] and "rerank" not in frozen
    assert len(sclient.get("/api/users/7/events").json()) == 2
    assert sclient.delete("/api/users/7/events").json() == {"cleared": 2, "via": "memory"}
    assert sclient.post("/api/events", json={"user_id": 7, "app_id": 5}).status_code == 404


def test_history_and_because_endpoints(sclient):
    h = sclient.get("/api/users/7/history").json()
    assert [i["app_id"] for i in h["items"]] == [104, 103, 100] and h["stats"]["games"] == 3
    assert h["items"][0]["rating"] == "ok" and h["items"][0]["is_recommended"] is False
    assert [i["app_id"] for i in sclient.get("/api/users/7/history", params={"sort": "hours"}).json()["items"]] == [
        104, 100, 103]
    assert sclient.get("/api/users/7/history", params={"sort": "bad"}).status_code == 422
    rows = sclient.get("/api/because/7", params={"k": 2}).json()["rows"]
    assert [r["kind"] for r in rows] == ["most_played", "recent_positive"] and rows[0]["anchor"]["title"] == "g100"
    assert [i["app_id"] for i in rows[0]["items"]] == [101, 105] and rows[0]["items"][0]["price_final"] == 0.0
    assert sclient.get("/api/because/999").json()["rows"] == []
