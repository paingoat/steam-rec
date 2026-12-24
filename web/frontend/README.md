# steam-rec web frontend

Next.js 16 (App Router, Cache Components) + Tailwind 4. A thin UI over the offline demo `steam_rec.serving.demo.Demo`
(see `docs/web-demo.md`). It never touches the pipeline or the data directly; everything goes through the backend API.

```bash
npm install
npm run dev            # http://localhost:3000
npm run lint && npm run build
```

Without `NEXT_PUBLIC_API_URL` the site runs on **mock data** (`src/lib/mock.ts`, same shape as `Demo` output) and shows
a yellow "Mock data" badge. To use the real backend, create `.env.local`:

```
NEXT_PUBLIC_API_URL=http://localhost:8000
```

`NEXT_PUBLIC_*` is inlined at build time, so rebuild after changing it.

## Pages

| Route | What | Data |
|---|---|---|
| `/login` | Sign in with a numeric `user_id` (cookie `uid`, no password); sample users of the current run | `GET /api/health` (`known_sample`) |
| `/discover?model=<name>` | Feature [1]: the user's precomputed top-20 (serving bundle v4.1, default Fusion), Recent Activity strip (last 8 reviewed games, `RecentActivity`), model bar below it (`ModelPicker`: dropdown grouped by family, list from `GET /api/models`, description and metrics inline), `mode`/`run` folded into "Technical details", per-card reason box ("Because you played" / "Similar to" / "Trending", from `reason`), hit cards (corner ribbon + gold glow + `HitPixels` when `hit` is set), "New release" badge for games outside the CF index, popularity fallback notice, re-rank banner and ▲/▼ arrows after "I just played this"; below the top-20, two Steam-like "More Like X" carousels (`BecauseCarousel`) | `GET /api/models`, `GET /api/recommend/{user_id}`, `GET /api/because/{user_id}`, `GET /api/users/{user_id}/history` |
| `/game/[app_id]` | Game detail + **Similar Titles** (feature [2]: game tags + genres → cold-start over the extended catalog, game itself excluded) + "I just played this 👍 / didn't like it 👎" (event → Kafka → re-ranked feed) | `GET /api/games/{app_id}`, `GET /api/games/{app_id}/similar`, `POST /api/events` |
| `/browse?tags=a,b` / `/browse?q=` | Top categories, Genres + tag filter sidebar (cold-start by tags), title search | `GET /api/tags`, `GET /api/genres`, `GET /api/recommend/tags`, `GET /api/games?q=` |
| `/history?sort=recent\|hours` | Play history of the signed-in user (reviews before 2022-11-01, hours on record, 👍/👎), opened from the account dropdown (top right) | `GET /api/users/{id}/history` |
| `/about` | Dataset, pipeline (static, `src/lib/report.ts`); models and the benchmark table + online hit-rate from the manifest | `GET /api/models` |

`/discover` needs a session; the other pages are public.

## API contract expected from the backend

All responses are JSON. Item lists follow `RecResult` / `RecItem` in `src/lib/types.ts`.

| Endpoint | Returns | Backend implementation |
|---|---|---|
| `GET /api/users/{user_id}` | `{user_id, known}` | `user_id in demo.known` |
| `GET /api/recommend/{user_id}?model=` | `RecResult` (`score` is `null` for v4.1 lists) | `demo.for_user(user_id, model)` |
| `GET /api/recommend/tags?tags=a&tags=b` | `RecResult` | `demo.for_new_user(tags)`; empty list → popularity fallback |
| `GET /api/games/{app_id}` | `GameDetail` or 404 | row of `demo.games` (extended catalog) by `app_id`, **all** tags |
| `GET /api/games/{app_id}/similar` | `RecResult` | `for_new_user(game tags)` with k+1, drop the game itself, keep k |
| `GET /api/games?q=` | `GameDetail[]` | case-insensitive title match on `demo.games`, limit ~20 |
| `GET /api/tags` | `string[]` | `demo.tag_vocab` without `g_`/`c_` tokens (normalized: lowercase, `_`) |
| `GET /api/genres` | `string[]` | `g_*` tokens of `demo.tag_vocab` (game genres only); sent back as tags |
| `GET /api/health` | `{run_id, cf_run_id, version, games, users, k, k_user, models, default_model, known_sample, topk_cached, rerank}` | `known_sample` = 4 users with a precomputed top-K |
| `GET /api/models` | `ModelsResponse {default, run_id, groups, models: ModelInfo[]}` | manifest registry of the serving bundle |
| `POST /api/events` | `{ok, via, consumed, ms, event}` | server action `playedGame` ("I just played this" on `/game/[app_id]`) |
| `DELETE /api/users/{id}/events` | `{cleared}` | server action `resetActivity` ("Reset activity" on `/discover`) |

Every `RecItem` should also carry `price_final` and `positive_ratio` from `demo.games` (Demo itself does not return
them); the UI hides them when missing. Enable CORS for the frontend origin. In FastAPI, declare
`/api/recommend/tags` before `/api/recommend/{user_id}` so `tags` is not parsed as a user id.

## Layout

```
src/app/         routes (page.tsx, loading.tsx, error.tsx, not-found.tsx), actions.ts = login/logout
src/components/  SiteHeader/Footer, NavTabs, DiscoverCard, BrowseRow, GameTile, GameImage, TagFilter, Rating, Skeleton
src/lib/         api.ts (fetch + mock switch), mock.ts, types.ts, session.ts, report.ts, format.ts
```

Game images come from Steam's public CDN (`header.jpg`, `capsule_616x353.jpg`) and fall back to the title when missing.
