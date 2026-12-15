"""FastAPI backend cho web demo: adapter mỏng quanh steam_rec.serving (xem docs/web-demo.md).

Dữ liệu: serving bundle v4.1 (data/serving/v4.1, scripts/demo/fetch_serving.py). Danh sách model lấy từ manifest
(GET /api/models), mặc định H1 = SASRec + 0.25·EASE; top-K từng model nạp lười khi được hỏi. Cold-start theo tag và
game tương tự dùng CB tag trên catalog mở rộng của bundle. Thiếu bundle thì quay về Demo cũ (v2 + data/replay).
Những gì Demo chưa có (tìm theo tên, chi tiết game, game tương tự) viết ở đây.
Chạy từ gốc repo:  uv run --group web uvicorn main:app --app-dir web/backend --port 8000
"""

from __future__ import annotations

import json
import logging
import os
import sys
import time
import uuid
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated

import numpy as np
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel

sys.path.insert(0, str(Path(__file__).resolve().parent))
import rerank

LOG = logging.getLogger("steam_rec.web")

K = int(os.environ.get("STEAM_REC_K", "10"))  # game tương tự, cold-start theo tag, tìm kiếm
K_USER = int(os.environ.get("STEAM_REC_K_USER", "20"))  # list cá nhân: đủ top-20 để thấy slot new-hot (hạng 20)
ORIGINS = os.environ.get("STEAM_REC_CORS", "http://localhost:3000,http://127.0.0.1:3000").split(",")
NON_TAG_PREFIXES = ("g_", "c_")
# Steam "genres" gồm cả loại phần mềm và nhãn nội dung; sidebar Genres chỉ giữ thể loại game
NOT_GAME_GENRES = {"accounting", "animation_modeling", "audio_production", "design_illustration", "education",
                   "game_development", "gore", "movie", "nudity", "photo_editing", "sexual_content",
                   "software_training", "utilities", "video_production", "violent", "web_publishing"}

state: dict = {}


def find_run(lake: Path) -> str:
    """Như serving.demo.latest_run nhưng đọc thẳng thư mục. Trước v2, LocalStore.list trả '\\' trên Windows nên
    latest_run không thấy run nào (đã sửa trong core, giữ hàm này làm dự phòng). Ưu tiên run full mới nhất."""
    runs = sorted(p.parent.parent.name for p in (lake / "artifacts").glob("*/stages/recommend.json"))
    if not runs:
        raise SystemExit(f"no run with a finished 'recommend' stage in {lake}; run scripts/demo/fetch_bundle.py")

    def scale(r: str) -> str | None:
        f = lake / "artifacts" / r / "run.json"
        return json.loads(f.read_text(encoding="utf-8")).get("scale") if f.exists() else None

    full = [r for r in runs if scale(r) == "full"]
    return (full or runs)[-1]


def init(demo) -> None:
    """Gắn một Demo đã tạo vào state (lifespan gọi hàm này; test gọi trực tiếp với lake giả)."""
    vocab = list(demo.tag_vocab)
    state.setdefault("events", rerank.EventStore())
    state.setdefault("kafka", None)
    state.update(demo=demo,
                 # v2: CB gộp genres (g_*) và categories (c_*) vào vocab tag; UI chỉ dùng tag thường + genres
                 tags=[t for t in vocab if not t.startswith(NON_TAG_PREFIXES)],
                 genres=sorted(t for t in vocab if t.startswith("g_") and t[2:] not in NOT_GAME_GENRES))


@asynccontextmanager
async def lifespan(_: FastAPI):
    from steam_rec.common.config import load_config
    from steam_rec.serving.bundle import SERVING_DIR, ServingDemo, has_bundle
    from steam_rec.serving.demo import Demo
    from steam_rec.storage.store import get_store

    k = max(K_USER, K + 1)  # k+1 để /similar còn đủ K sau khi bỏ chính game đó; mỗi endpoint tự cắt còn K hoặc K_USER
    sd = Path(os.environ.get("STEAM_REC_SERVING_DIR") or SERVING_DIR)
    if has_bundle(sd):
        init(ServingDemo(sd, k=k))
    else:  # deprecated: bundle v2 (data/lake) + top-20 v4.1 (data/replay)
        cfg = load_config("demo")
        run_id = os.environ.get("STEAM_REC_RUN_ID") or find_run(cfg.resolve_path(cfg.storage.local_root))
        init(Demo(cfg, get_store(cfg), run_id=run_id, k=k))
    if os.environ.get("STEAM_REC_KAFKA"):   # e.g. 127.0.0.1:9094 (host) or kafka:9092 (steam-rec-net)
        try:
            state["kafka"] = rerank.KafkaBridge(os.environ["STEAM_REC_KAFKA"], state["events"],
                                                with_reviews=os.environ.get("STEAM_REC_RERANK_REVIEWS") == "1")
        except Exception as e:  # noqa: BLE001 - no broker: events are kept in memory only
            LOG.warning("kafka disabled: %s", e)
    yield
    if state.get("kafka") is not None:
        state["kafka"].close()
    state.clear()


app = FastAPI(title="steam-rec web API", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=ORIGINS, allow_methods=["GET", "POST", "DELETE"], allow_headers=["*"])


def game_row(app_id: int) -> dict:
    """Game theo app_id từ catalog mở rộng (demo.games: có cả game lạnh ngoài index CF, indexed=False)."""
    g = state["demo"].games.loc[app_id]
    return {"app_id": int(app_id), "title": g.title, "rating": g.rating, "positive_ratio": int(g.positive_ratio),
            "price_final": float(g.price_final), "tags": [str(t) for t in (g.tags if g.tags is not None else [])],
            "indexed": bool(g.indexed)}


def finish(res: dict, exclude: int | None = None, k: int | None = None) -> dict:
    """Bỏ game bị loại, cắt còn k (mặc định K), đánh lại rank, thêm price_final/positive_ratio từ catalog."""
    games = state["demo"].games
    items = [it for it in res["items"] if it["app_id"] != exclude][: k or K]
    for rank, it in enumerate(items, 1):
        g = games.loc[it["app_id"]]
        it.update(rank=rank, tags=[str(t) for t in it["tags"]], price_final=float(g.price_final),
                  positive_ratio=int(g.positive_ratio), indexed=bool(g.indexed))
    return {**res, "items": items}


@app.get("/api/health")
def health() -> dict:
    d = state["demo"]
    b = getattr(d, "bundle", None)
    return {"ok": True, "run_id": d.stream_run_id or d.run_id, "cf_run_id": d.run_id, "games": len(d.games),
            "users": len(d.known), "k": K, "k_user": K_USER, "models": d.models, "default_model": d.default_model,
            "known_sample": sorted(d.known)[:4], "version": getattr(d, "version", None),
            "topk_cached": b.cached() if b is not None else None,
            "rerank": {"kafka": state.get("kafka") is not None, "topics": getattr(state.get("kafka"), "topics", []),
                       "users_with_events": state["events"].users(), "events_consumed": state["events"].consumed}}


def model_info(name: str) -> dict:
    """Một mục registry của manifest (nhãn, nhóm, mô tả, số liệu offline, hit-rate Kafka tham chiếu)."""
    d = state["demo"]
    b = getattr(d, "bundle", None)
    m = b.info(name) if b is not None else {}
    return {"name": name, "label": m.get("label", name), "group": m.get("group", "hybrid"),
            "description": m.get("description", ""), "default": name == d.default_model,
            "order": m.get("order", d.models.index(name)), "offline_test_B": m.get("offline_test_B"),
            "hit_rate": m.get("hit_rate"), "cold_share": m.get("cold_share")}


@app.get("/api/models")
def models() -> dict:
    d = state["demo"]
    b = getattr(d, "bundle", None)
    groups = b.manifest.get("groups") if b is not None else None
    return {"default": d.default_model, "run_id": d.stream_run_id or d.run_id,
            "groups": groups or sorted({model_info(m)["group"] for m in d.models}),
            "models": [model_info(m) for m in d.models]}


@app.get("/api/users/{user_id}")
def user(user_id: int) -> dict:
    return {"user_id": user_id, "known": user_id in state["demo"].known}


# Khai báo trước /api/recommend/{user_id} để "tags" không bị hiểu là user_id
@app.get("/api/recommend/tags")
def recommend_tags(tags: Annotated[list[str] | None, Query()] = None) -> dict:
    return finish(state["demo"].for_new_user([t for t in tags or [] if t.strip()]))


@app.get("/api/recommend/{user_id}")
def recommend_user(user_id: int, model: str | None = None,
                   exclude: Annotated[list[int] | None, Query()] = None, rerank_events: bool = Query(True, alias="rerank")
                   ) -> dict:
    """Top-K tính sẵn (snapshot 01/11/2022) của một model trong manifest (mặc định: default_model). exclude: app_id
    user đã review/sở hữu mà web biết; top-K và fallback popularity đều bỏ các game này.
    rerank (mặc định bật): nếu user có event mới (Kafka steam.web.events), bỏ game vừa chơi và sắp lại list theo
    rule (rerank.py); list tính sẵn không đổi."""
    d = state["demo"]
    model = model or d.default_model
    if model not in d.models:
        raise HTTPException(404, {"error": f"unknown model {model!r}", "models": d.models})
    events = state["events"].get(user_id) if rerank_events else []
    if not events:
        return mark_hits(user_id, explain(user_id, finish(d.for_user(user_id, model=model, exclude_app_ids=exclude),
                                                              k=K_USER)))
    played = list(dict.fromkeys(int(e["app_id"]) for e in events))
    frozen = finish(d.for_user(user_id, model=model, exclude_app_ids=exclude), k=K_USER)
    res = finish(d.for_user(user_id, model=model, exclude_app_ids=[*(exclude or []), *played]), k=K_USER)
    res = rerank.apply(d, res, events)
    in_list = {it["app_id"] for it in frozen["items"]}
    res["rerank"] |= {"removed": [a for a in played if a in in_list],
                      "events": [event_row(e) for e in reversed(events)]}
    return mark_hits(user_id, explain(user_id, res))


REPLAY = Path(os.environ.get("STEAM_REC_REPLAY")
              or Path(__file__).resolve().parents[2] / "data" / "replay" / "replay_test.parquet")


def replay_hits() -> dict[int, dict[int, dict]]:
    """Review tích cực của user demo trong giai đoạn test (01/11 → 31/12/2022, data/replay/replay_test.parquet):
    user_id -> {app_id: {date, hours}}. Cùng định nghĩa "hit" với hit-rate tham chiếu (docs/streaming-kafka.md mục 4).
    Nạp lười một lần; thiếu file thì rỗng (không đánh dấu)."""
    if "hits" not in state:
        hits: dict[int, dict[int, dict]] = {}
        if REPLAY.exists():
            import pandas as pd
            t = pd.read_parquet(REPLAY, columns=["user_id", "app_id", "is_recommended", "hours", "date"])
            t = t[t["is_recommended"] & t["user_id"].isin(state["demo"].known)].sort_values("date")
            for u, a, h, dt in zip(t["user_id"], t["app_id"], t["hours"], t["date"], strict=True):
                hits.setdefault(int(u), {}).setdefault(int(a), {"date": str(dt), "hours": round(float(h), 1)})
        else:
            LOG.warning("no replay at %s: recommendations are not marked as hits", REPLAY)
        state["hits"] = hits
    return state["hits"]


def mark_hits(user_id: int, res: dict) -> dict:
    """Gắn `hit` cho game trong list mà user thật sự review tích cực sau ảnh chụp 01/11/2022 (model không biết trước)."""
    mine = replay_hits().get(user_id, {})
    for it in res["items"]:
        if it["app_id"] in mine:
            it["hit"] = mine[it["app_id"]]
    return res


def explain(user_id: int, res: dict) -> dict:
    """Dòng lý do kiểu Steam ("Recommended because you played ...") cho từng game, suy ra sau khi đã có list (không
    phải lý do bên trong model): game user review tích cực có game này trong top-50 hàng xóm EASE, không có thì game
    trong lịch sử chung nhiều tag nhất (>= 2 tag), game của hệ popularity thì "popular". Thiếu history thì bỏ qua."""
    d = state["demo"]
    b = getattr(d, "bundle", None)
    h = b.user_history(user_id) if b is not None and hasattr(b, "user_history") else None
    if h is None or not len(h["app"]):
        return res
    games = d.games
    played = {}  # app_id -> {app_id, title, hours}, chơi nhiều giờ nhất trước
    for i in np.argsort(-h["hours"], kind="stable"):
        a = int(h["app"][i])
        if h["pos"][i] and a in games.index and a not in played:
            played[a] = {"app_id": a, "title": games.at[a, "title"], "hours": round(float(h["hours"][i]), 1)}
    via_nb: dict[int, list[dict]] = {}
    for a, g in played.items():
        for n in b.neighbors(a):
            via_nb.setdefault(n, []).append(g)
    tags = {a: [str(t) for t in (games.at[a, "tags"] if games.at[a, "tags"] is not None else [])] for a in played}
    for it in res["items"]:
        if it["source"].startswith("pop"):
            it["reason"] = {"kind": "popular", "games": [], "tags": []}
        elif it["app_id"] in via_nb:
            it["reason"] = {"kind": "played", "games": via_nb[it["app_id"]][:3], "tags": []}
        else:
            own = [str(t) for t in (games.at[it["app_id"], "tags"] if games.at[it["app_id"], "tags"] is not None
                                    else [])]
            best = max(played, key=lambda a: len(set(own) & set(tags[a])), default=None)
            shared = [t for t in own if best is not None and t in tags[best]]
            if len(shared) >= 2:
                it["reason"] = {"kind": "tags", "games": [played[best]], "tags": shared[:3]}
    return res


def event_row(e: dict) -> dict:
    games = state["demo"].games
    a = int(e["app_id"])
    return {"app_id": a, "title": games.at[a, "title"] if a in games.index else str(a),
            "is_recommended": bool(e.get("is_recommended", True)), "ts": e.get("ts"), "source": e.get("source"),
            "via": e.get("via", "memory")}


class EventIn(BaseModel):
    user_id: int
    app_id: int
    is_recommended: bool = True
    hours: float | None = None


@app.post("/api/events")
def post_event(ev: EventIn) -> dict:
    """Event mới của user (ví dụ "I just played this"): gửi vào Kafka steam.web.events rồi chờ consumer đọc lại
    (tối đa 3 s) để feed cập nhật ngay; không có Kafka thì ghi thẳng vào bộ nhớ."""
    if ev.app_id not in state["demo"].games.index:
        raise HTTPException(404, f"app_id {ev.app_id} not in catalog")
    e = {**ev.model_dump(), "event_id": uuid.uuid4().hex, "ts": datetime.now(UTC).isoformat(timespec="seconds"),
         "source": "web"}
    bridge = state.get("kafka")
    t0 = time.perf_counter()
    if bridge is None:
        state["events"].add({**e, "via": "memory"})
        return {"ok": True, "via": "memory", "consumed": True, "ms": 0.0, "event": event_row(e)}
    waiter = state["events"].expect(e["event_id"])
    try:
        bridge.send(e)
    except Exception as err:
        raise HTTPException(503, f"kafka unavailable: {err}") from err
    consumed = waiter.wait(3.0)
    return {"ok": True, "via": "kafka", "topic": rerank.TOPIC, "consumed": consumed,
            "ms": round((time.perf_counter() - t0) * 1000, 1), "event": event_row(e)}


@app.get("/api/users/{user_id}/history")
def user_history(user_id: int, sort: str = Query("recent", pattern="^(recent|hours)$"),
                 limit: Annotated[int, Query(ge=1, le=1000)] = 500) -> dict:
    """Lịch sử review của user trước ảnh chụp 01/11/2022 (history.parquet của bundle): mới nhất trước hoặc chơi
    nhiều giờ nhất trước; mỗi dòng kèm giá, rating từ catalog."""
    d = state["demo"]
    if not hasattr(d, "history"):
        raise HTTPException(503, "history needs the serving bundle v4.1 (scripts/demo/fetch_serving.py)")
    res = d.history(user_id, limit=limit, sort=sort)
    games = d.games
    for it in res["items"]:
        if it["app_id"] in games.index:
            g = games.loc[it["app_id"]]
            it.update(rating=g.rating, price_final=float(g.price_final), positive_ratio=int(g.positive_ratio))
    return res


@app.get("/api/because/{user_id}")
def because(user_id: int, k: Annotated[int, Query(ge=1, le=30)] = 12) -> dict:
    """Hàng "Because you played X": X = game chơi nhiều giờ nhất và game review tích cực gần nhất; gợi ý = hàng
    xóm EASE của X (bỏ game user đã review), game lạnh hoặc thiếu thì bù bằng tag."""
    d = state["demo"]
    if not hasattr(d, "because"):
        return {"user_id": user_id, "rows": []}
    res = d.because(user_id, k=k)
    res["rows"] = [{**r, "items": finish({"items": r["items"]}, k=k)["items"]} for r in res["rows"]]
    return res


@app.get("/api/users/{user_id}/events")
def user_events(user_id: int) -> list[dict]:
    return [event_row(e) for e in reversed(state["events"].get(user_id))]


@app.delete("/api/users/{user_id}/events")
def clear_events(user_id: int) -> dict:
    """Xoá event của user. Có Kafka: ghi một event {"type": "clear"} vào topic (log bền, backend khởi động lại cũng
    thấy) rồi chờ consumer đọc lại; không có Kafka: xoá trong bộ nhớ."""
    bridge = state.get("kafka")
    n = len(state["events"].get(user_id))
    if bridge is None:
        state["events"].clear(user_id)
        return {"cleared": n, "via": "memory"}
    e = {"type": "clear", "user_id": user_id, "event_id": uuid.uuid4().hex,
         "ts": datetime.now(UTC).isoformat(timespec="seconds")}
    waiter = state["events"].expect(e["event_id"])
    try:
        bridge.send(e)
    except Exception as err:
        raise HTTPException(503, f"kafka unavailable: {err}") from err
    return {"cleared": n, "via": "kafka", "consumed": waiter.wait(3.0)}


@app.get("/api/games")
def search(q: str = "", limit: Annotated[int, Query(ge=1, le=50)] = 20) -> list[dict]:
    d, needle = state["demo"], q.strip().lower()
    if not needle:
        return []
    hits = d.games[d.games["title"].str.lower().str.contains(needle, regex=False)]
    hits = hits.sort_values("pop", ascending=False, kind="stable").index[:limit]  # game phổ biến lên trước
    return [game_row(int(a)) for a in hits]


@app.get("/api/games/{app_id}")
def game(app_id: int) -> dict:
    if app_id not in state["demo"].games.index:
        raise HTTPException(404, f"app_id {app_id} not in catalog")
    return game_row(app_id)


@app.get("/api/games/{app_id}/similar")
def similar(app_id: int) -> dict:
    g = game(app_id)
    genres = state["demo"].games.loc[app_id].get("genres") if "genres" in state["demo"].games.columns else None
    # bundle v4.1: genres are g_* tokens of the CB vocab too (same normalisation as the tags)
    extra = [f"g_{x}" for x in genres] if genres is not None and not isinstance(genres, float) else []
    return finish(state["demo"].for_new_user(g["tags"] + extra), exclude=app_id)


@app.get("/api/tags")
def tags() -> list[str]:
    return state["tags"]


@app.get("/api/genres")
def genres() -> list[str]:
    """Token genre của Steam (ví dụ g_action), gửi lại nguyên dạng qua /api/recommend/tags."""
    return state["genres"]
