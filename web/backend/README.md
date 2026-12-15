# steam-rec web backend

FastAPI adapter around `steam_rec.serving` (see `docs/web-demo.md`). It serves the API contract in
`web/frontend/README.md`. Everything comes from the **serving bundle v4.1** in `data/serving/v4.1`: personal lists of
every system in the manifest (15 today, `h1` default, each system's top-20 loaded on first use), cold-start by tags and
similar games over the extended catalog, the popularity fallback (last 30 days). Rule-based re-ranking from Kafka
events lives in `rerank.py`. Dependencies live in the `web` dependency group, not in `[project].dependencies`.

```bash
# from the repo root, once
uv run --with huggingface_hub python scripts/demo/fetch_serving.py   # data/serving/v4.1 (+ data/replay)

# run (http://localhost:8000, docs at /docs); add STEAM_REC_KAFKA=127.0.0.1:9094 to re-rank from Kafka events
uv run --group web uvicorn main:app --app-dir web/backend --port 8000
```

On Windows (PowerShell), `.\web\backend\run.ps1` does the same with auto-reload, from any folder.

`ServingDemo` is created once at startup (about 1 s, ~270 MB RSS; ~560 MB after every system and the tag queries have
been used). Without `data/serving/v4.1` the backend falls back to the deprecated v2 bundle + `data/replay`.

## Windows

Both Windows problems found while building the web (yaml read with the OS encoding, `LocalStore.list` returning `\`)
are **fixed in core since v2**, so `PYTHONUTF8=1` is no longer required (still harmless; not yet re-checked on a
Windows machine). `find_run()` stays as a fallback: it scans `data/lake/artifacts/*/stages/recommend.json` and, like
`latest_run`, prefers the newest full run.

## Settings (env vars)

| var | default | meaning |
|---|---|---|
| `STEAM_REC_SERVING_DIR` | `data/serving/v4.1` | serving bundle to load |
| `STEAM_REC_TOPK_CACHE` | `6` | systems kept in memory (LRU of dense top-K matrices, ~8 MB each) |
| `STEAM_REC_KAFKA` | unset | Kafka bootstrap for re-ranking events (`127.0.0.1:9094` from the host, `kafka:9092` in Docker); unset = events kept in memory |
| `STEAM_REC_RERANK_LAMBDA` | `0.01` | weight of the tag-similarity boost |
| `STEAM_REC_RERANK_REVIEWS` | unset | `1` = also read `steam.reviews` (replay) as events |
| `STEAM_REC_RUN_ID` | newest full run in `data/lake` | deprecated fallback: pin the v2 bundle run |
| `STEAM_REC_K_USER` | `20` | items per personal list (the new-hot slot of `h1_new_hot` is rank 20) |
| `STEAM_REC_K` | `10` | items per similar / tag list |
| `STEAM_REC_CORS` | `http://localhost:3000,http://127.0.0.1:3000` | allowed frontend origins (comma-separated) |

## Endpoints

| Endpoint | Notes |
|---|---|
| `GET /api/health` | `run_id`, `version`, number of games/users, `k`, `k_user`, `models`, `default_model`, `known_sample` (4 users with a top-K, for the login page), `topk_cached`, `rerank` (Kafka on/off, events consumed) |
| `GET /api/models` | the manifest registry: `name, label, group, description, default, order, offline_test_B {warm, full, cold, recall@20_full}, hit_rate, cold_share` |
| `GET /api/users/{user_id}` | `{user_id, known}` |
| `GET /api/recommend/{user_id}?model=<any manifest model>&exclude=730&exclude=570&rerank=true` | `demo.for_user`, default `h1`, `STEAM_REC_K_USER` items, `score: null`; unknown user → popularity fallback. Both drop the `exclude` app_ids. Unknown model → 404 with the list. With events for the user (and `rerank` on): played games removed, list re-ranked, `prev_rank`/`boost` per item and a `rerank` block. Each item may carry `reason` (Steam-style "because you played" / shared tags / popular, derived after the list from `history.parquet` + `item_neighbors.parquet`) and `hit` (`{date, hours}`: positive review in `data/replay/replay_test.parquet` after 2022-11-01, override with `STEAM_REC_REPLAY`); see `docs/web-demo.md` |
| `GET /api/because/{user_id}?k=12` | "More Like X" rows: `kind` (`most_played` / `recent_positive`), `anchor` (game X, hours, date), `items` (EASE neighbours of X minus the user's reviewed games; `source` `ease` or `cb-tags`) |
| `GET /api/users/{user_id}/history?sort=recent\|hours&limit=500` | reviews before 2022-11-01 (`hours`, `date`, `is_recommended`, catalog fields) and `stats` |
| `POST /api/events` `{user_id, app_id, is_recommended}` | new event → Kafka `steam.web.events` (waits ≤ 3 s for the consumer) or memory |
| `GET` / `DELETE /api/users/{user_id}/events` | the user's recent events / clear them |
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
