"""FastAPI backend cho web demo: adapter mỏng quanh steam_rec.serving.demo.Demo (xem docs/web-demo.md).

Không sửa src/steam_rec/. Những gì Demo chưa có (tìm theo tên, chi tiết game, game tương tự) viết ở đây.
Gợi ý cho user lấy từ top-20 của v4.1 (data/replay, scripts/demo/fetch_stream.py), mặc định H1 = SASRec + 0.25·EASE;
cold-start theo tag và game tương tự dùng CB tag của bundle v2 (data/lake, scripts/demo/fetch_bundle.py).
Chạy từ gốc repo:  uv run --group web uvicorn main:app --app-dir web/backend --port 8000
"""

from __future__ import annotations

import json
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware

K = int(os.environ.get("STEAM_REC_K", "10"))  # game tương tự, cold-start theo tag, tìm kiếm
K_USER = int(os.environ.get("STEAM_REC_K_USER", "20"))  # list cá nhân: đủ top-20 để thấy slot new-hot (hạng 20)
ORIGINS = os.environ.get("STEAM_REC_CORS", "http://localhost:3000,http://127.0.0.1:3000").split(",")
Model = Literal["h1", "h1_new_hot", "sasrec", "ease", "pop_recent_ext"]  # 5 hệ v4.1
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
    state.update(demo=demo,
                 # v2: CB gộp genres (g_*) và categories (c_*) vào vocab tag; UI chỉ dùng tag thường + genres
                 tags=[t for t in vocab if not t.startswith(NON_TAG_PREFIXES)],
                 genres=sorted(t for t in vocab if t.startswith("g_") and t[2:] not in NOT_GAME_GENRES))


@asynccontextmanager
async def lifespan(_: FastAPI):
    from steam_rec.common.config import load_config
    from steam_rec.serving.demo import Demo
    from steam_rec.storage.store import get_store

    cfg = load_config("demo")
    run_id = os.environ.get("STEAM_REC_RUN_ID") or find_run(cfg.resolve_path(cfg.storage.local_root))
    # k+1 để /similar còn đủ K sau khi bỏ chính game đó; mỗi endpoint tự cắt còn K hoặc K_USER
    init(Demo(cfg, get_store(cfg), run_id=run_id, k=max(K_USER, K + 1)))
    yield
    state.clear()


app = FastAPI(title="steam-rec web API", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=ORIGINS, allow_methods=["GET"], allow_headers=["*"])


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
    # run_id: run của top-K cá nhân (v4.1); cf_run_id: bundle v2 (catalog CB, cold-start theo tag, popularity)
    return {"ok": True, "run_id": d.stream_run_id or d.run_id, "cf_run_id": d.run_id, "games": len(d.games),
            "users": len(d.known), "k": K, "k_user": K_USER, "models": d.models, "default_model": d.default_model,
            "known_sample": sorted(d.known)[:4]}


@app.get("/api/users/{user_id}")
def user(user_id: int) -> dict:
    return {"user_id": user_id, "known": user_id in state["demo"].known}


# Khai báo trước /api/recommend/{user_id} để "tags" không bị hiểu là user_id
@app.get("/api/recommend/tags")
def recommend_tags(tags: Annotated[list[str] | None, Query()] = None) -> dict:
    return finish(state["demo"].for_new_user([t for t in tags or [] if t.strip()]))


@app.get("/api/recommend/{user_id}")
def recommend_user(user_id: int, model: Model = "h1",
                   exclude: Annotated[list[int] | None, Query()] = None) -> dict:
    """Top-K tính sẵn của v4.1 (snapshot 01/11/2022). exclude: app_id user đã review/sở hữu mà web biết; top-K và
    fallback popularity đều bỏ các game này."""
    d = state["demo"]
    if model not in d.models:
        raise HTTPException(503, f"model {model} not loaded: run scripts/demo/fetch_stream.py (data/replay)")
    return finish(d.for_user(user_id, model=model, exclude_app_ids=exclude), k=K_USER)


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
    return finish(state["demo"].for_new_user(g["tags"]), exclude=app_id)


@app.get("/api/tags")
def tags() -> list[str]:
    return state["tags"]


@app.get("/api/genres")
def genres() -> list[str]:
    """Token genre của Steam (ví dụ g_action), gửi lại nguyên dạng qua /api/recommend/tags."""
    return state["genres"]
