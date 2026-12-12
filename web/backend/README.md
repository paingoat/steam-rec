# steam-rec web backend

FastAPI adapter around `steam_rec.serving.demo.Demo` (see `docs/web-demo.md`). It serves the API contract in
`web/frontend/README.md`. Personal lists come from the v4.1 top-20 in `data/replay` (models `h1` (default),
`h1_new_hot`, `sasrec`, `ease`, `pop_recent_ext`); cold-start by tags, similar games and the popularity fallback come
from the v2 bundle in `data/lake`. Dependencies live in the `web` dependency group, not in `[project].dependencies`.

```bash
# from the repo root, once
uv run --with huggingface_hub python scripts/demo/fetch_bundle.py   # data/lake
uv run --with huggingface_hub python scripts/demo/fetch_stream.py   # data/replay

# run (http://localhost:8000, docs at /docs)
uv run --group web uvicorn main:app --app-dir web/backend --port 8000
```

On Windows (PowerShell), `.\web\backend\run.ps1` does the same with auto-reload, from any folder.

`Demo` is created once at startup (about 1.5 s, ~0.9 GB RAM), so the first request is not slow. The first start
copies the v2 parquet files to `data/cache/<run_id>/`. Without `data/replay`, `/api/recommend/{user_id}` answers 503.

## Windows

Both Windows problems found while building the web (yaml read with the OS encoding, `LocalStore.list` returning `\`)
are **fixed in core since v2**, so `PYTHONUTF8=1` is no longer required (still harmless; not yet re-checked on a
Windows machine). `find_run()` stays as a fallback: it scans `data/lake/artifacts/*/stages/recommend.json` and, like
`latest_run`, prefers the newest full run.

## Settings (env vars)

| var | default | meaning |
|---|---|---|
| `STEAM_REC_RUN_ID` | newest full run in `data/lake` | pin the v2 bundle run |
| `STEAM_REC_K_USER` | `20` | items per personal list (the new-hot slot of `h1_new_hot` is rank 20) |
| `STEAM_REC_K` | `10` | items per similar / tag list |
| `STEAM_REC_CORS` | `http://localhost:3000,http://127.0.0.1:3000` | allowed frontend origins (comma-separated) |

## Endpoints

| Endpoint | Notes |
|---|---|
| `GET /api/health` | `run_id` (v4.1 lists), `cf_run_id` (v2 bundle), number of games/users, `k`, `k_user`, `models`, `default_model`, `known_sample` (4 users with a top-K, for the login page) |
| `GET /api/users/{user_id}` | `{user_id, known}` |
| `GET /api/recommend/{user_id}?model=h1\|h1_new_hot\|sasrec\|ease\|pop_recent_ext&exclude=730&exclude=570` | `demo.for_user`, default `h1`, `STEAM_REC_K_USER` items, `score: null`; unknown user → popularity fallback. Both drop the `exclude` app_ids (games the web knows the user reviewed). v2 models → 422 |
| `GET /api/recommend/tags?tags=a&tags=b` | `demo.for_new_user`, raw ("Open World") or normalized ("open_world") tags, or genre tokens (`g_rpg`) |
| `GET /api/games/{app_id}` | row of the extended catalog (`demo.games`, 46,418 games incl. new releases, `indexed` flag) with all tags, 404 if unknown |
| `GET /api/games/{app_id}/similar` | the game's tags → `for_new_user` with k+1, the game itself dropped |
| `GET /api/games?q=&limit=20` | case-insensitive title search, most popular first |
| `GET /api/tags` | `demo.tag_vocab` without the `g_`/`c_` tokens (normalized tags only) |
| `GET /api/genres` | the `g_*` tokens of `demo.tag_vocab`, minus software types and content labels |

Every list item also carries `price_final`, `positive_ratio` and `indexed` from the catalog. `Demo` is built with
`max(K_USER, K+1)` so `/similar` still has K items after dropping the game; each endpoint cuts its list back.

**Data note (CB tags, v2 bundle):** the v1 caveat about popular games with empty tags is gone: the v2 catalog fills tags from SteamSpy,
and only 6 of 30,715 games have none (for those, `/similar` returns `mode: "fallback:popularity (no known tags)"`).
Tag-only similarity still favours niche games with the same tags; see the backlog.

Tests: `uv run --group web pytest tests/unit/test_web_backend.py` (fake lake, no data needed).
