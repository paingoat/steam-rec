# Web demo — bàn giao cho người làm web

> Đọc file này trước khi làm phần web. Phần web là **tạm thời**: nó chỉ là một lớp vỏ quanh demo offline.
> Thiết kế chính là pipeline batch trong `src/steam_rec/` (Bronze → Silver/Gold → model → top-K) và sẽ còn được scale tiếp.

## Tình hình hiện tại (2026-12-12, v4.1)

- Hệ mặc định là **H1 = SASRec + 0.25·EASE** (weighted RRF), chọn trên val ở v4.1 (`reports/v4-tom-tat.md`). Web và
  CLI phục vụ top-20 tính sẵn của **5 hệ v4.1**: `h1` (mặc định), `h1_new_hot` (H1 + 1 slot game mới đang hot, phương
  án C), `sasrec`, `ease`, `pop_recent_ext` (popularity 30 ngày, có game mới). Top-20 là ảnh chụp ngày 01/11/2022
  (protocol B) của 100k user, run `20261207T160150Z-1aed5df-v3full`; **không có score**.
- Demo cần 2 nguồn dữ liệu, đều trên HF dataset **public** `paingoat/steam-rec-demo`, không nằm trong git (`data/` đã
  gitignore):

  | Thư mục local | Script | Nội dung | Dùng cho |
  |---|---|---|---|
  | `data/replay/` (~28 MB) | `fetch_stream.py` | `topk_stream.parquet` (top-20 v4.1), `catalog.parquet` (46.418 game, có game lạnh, cột `indexed`), `stream_manifest.json` | list cá nhân, catalog, trang game |
  | `data/lake/` (~113 MB) | `fetch_bundle.py` | bundle v2 `20261125T045027Z-dbf308a-v2full`: catalog 30.715 game được index, ma trận CB tag, popularity, top-K v2 (`als`, `cb`, `popularity`) | cold-start theo tag, game tương tự, fallback popularity |

  30.715 game có `indexed=True` trong catalog v4.1 trùng đúng với catalog v2, nên ma trận CB tag v2 vẫn dùng được.
- Silver/Gold full và checkpoint nằm trên Google Drive của chủ dự án. Web **không cần** phần này.
- Môi trường `demo` (`configs/demo.yaml`) dùng lake là thư mục `data/lake/` nên **không cần MinIO/SILO, Spark, Colab
  hay `.env`**. `Demo` tự đọc `data/replay/` nếu có (`steam_rec.serving.demo.STREAM_DIR`).

## Setup (một lần)

```bash
uv sync                                   # Python 3.13, giống pipeline
uv run --with huggingface_hub python scripts/demo/fetch_bundle.py   # bundle v2 -> verify SHA-256 -> data/lake
uv run --with huggingface_hub python scripts/demo/fetch_stream.py   # top-20 v4.1 -> verify SHA-256 -> data/replay
uv run steam-rec demo --env demo --user-id 671                       # kiểm tra nhanh: H1 (mặc định)
uv run steam-rec demo --env demo --user-id 671 --model h1_new_hot -k 20   # game lạnh có dấu [new]
uv run steam-rec demo --env demo --tags "RPG,Open World" -k 5        # cold-start theo tag
```

Luôn truyền `--env demo`. Nếu thiếu, env mặc định là `local`, sẽ cố kết nối S3/MinIO ở `127.0.0.1:9000` và báo lỗi.
Khi có dữ liệu mới trên HF, chạy lại hai script fetch. `Demo` tự chọn run full mới nhất trong lake; muốn cố định run
thì truyền `run_id`. Nếu chưa có `data/replay/`, `Demo` quay về hành vi v2 (`default_model = "als"`); web thì trả 503
cho `/api/recommend/{user_id}` cho tới khi chạy `fetch_stream.py`.

> **Windows:** 2 lỗi cũ (đọc yaml sai encoding, `LocalStore.list` trả `\\` nên không tìm thấy run) đã sửa trong core v2,
> không còn cần `PYTHONUTF8=1` hay `--run-id` (chưa xác nhận lại trên máy Windows). Xem "Known issues on Windows" trong `web/README.md`.

Web demo (Next.js + FastAPI) nằm ở `web/`; cách chạy xem `web/README.md`.

## Dùng demo trong web

Gọi `Demo` như một thư viện. Không gọi CLI qua subprocess, và **khởi tạo một lần khi app start** (khoảng 1.5 s: đọc và
sắp top-20 v4.1; lần đầu còn copy parquet v2 sang `data/cache/<run_id>/`). RAM khoảng 0.9 GB:

```python
from steam_rec.common.config import load_config
from steam_rec.serving.demo import Demo
from steam_rec.storage.store import get_store

cfg = load_config("demo")
demo = Demo(cfg, get_store(cfg), run_id=None, k=20)   # k cố định theo instance; top-20 v4.1 nên k ≤ 20

demo.for_user(671)                         # model mặc định = demo.default_model ("h1"); mỗi lần gọi ~2 ms
demo.for_user(671, model="h1_new_hot")     # demo.models = ["h1", "sasrec", "ease", "pop_recent_ext", "h1_new_hot"]
demo.for_user(671, model="als")            # model v2 (demo.legacy_models), top-K v2 chỉ nạp ở lần gọi đầu
demo.for_user(123, exclude_app_ids=[730, 570])  # user lạ: fallback popularity bỏ các game user đã review
demo.for_new_user(["RPG", "Open World"])   # cold-start theo tag (CB tag v2)
```

Output là `dict`:

| key | có khi | ý nghĩa |
|---|---|---|
| `mode` | luôn có | `precomputed:<model>`, `fallback:popularity (history-masked)` (user không có top-K, đã loại `exclude_app_ids`), `fallback:popularity (no history)` (user hoàn toàn mới), `cold-start:tags`, `fallback:popularity (no known tags)` |
| `items` | luôn có | list gồm `rank, app_id, title, score, rating, tags (≤5), source, indexed` |
| `user_id` | `for_user` | |
| `run_id` | `for_user` có top-K | run của list: v4.1 (`demo.stream_run_id`) hoặc bundle v2 (`demo.run_id`) với model v2 |
| `unknown_tags` | `cold-start:tags` | những tag không có trong vocab |

Trong `items`:
- `score` là `None` với top-20 v4.1, vì file nguồn không có score. Với popularity và cold-start theo tag thì có số.
- `indexed=False` nghĩa là game nằm ngoài index CF (game mới ra, do `h1_new_hot` hoặc `pop_recent_ext` gợi ý). Web
  hiện badge "New release" cho các game này.
- `source` thường là tên model. Nó là `pop_recent_ext-backfill` khi `exclude_app_ids` làm list ngắn hơn `k` (v4.1), và
  `popularity-backfill` khi CB v2 thiếu item.

`exclude_app_ids` (tùy chọn): danh sách `app_id` user đã review/sở hữu mà web biết (ví dụ lịch sử tương tác trên web).
Top-K precomputed đã tự mask toàn bộ lịch sử của user trong dataset (trước 01/11/2022 với v4.1). Với user **không** có
top-K, demo không có lịch sử của họ, nên web cần truyền `exclude_app_ids` để fallback không gợi ý lại game đã review.
CLI: `--exclude 730,570`. Fallback dùng popularity trên train của bundle v2.

Dữ liệu tham chiếu có sẵn trên object (chỉ đọc):
- `demo.known`: tập `user_id` có top-20 v4.1 (100.000 user), dùng để gợi ý user mẫu hoặc autocomplete. Ví dụ: `625`,
  `671`, `1004`, `1125`. `demo.known_v2`: 180.362 user của bundle v2.
- `demo.games`: DataFrame 46.418 game (catalog mở rộng), index `app_id`, các cột
  `title, rating, positive_ratio, price_final, tags, indexed, pop` (`pop` = popularity v2, 0 với game lạnh). Dùng cho
  tìm kiếm và trang game.
- `demo.catalog`: DataFrame 30.715 game được index (bundle v2), index `item_idx`, dùng nội bộ cho CB và popularity.
- `demo.tag_vocab`: 546 token đã chuẩn hóa (lowercase, `_` thay cho space/`-`): 460 tag thường + 86 token genre `g_*` và
  category `c_*` (CB v2 gộp genres/categories của Steam). `for_new_user` nhận cả `g_rpg`. Backend web trả tag thường ở
  `/api/tags` và genre game ở `/api/genres` (bỏ `c_*` và genre phần mềm/nhãn nội dung).
- Ảnh game: dùng URL công khai của Steam theo `app_id`, ví dụ
  `https://cdn.cloudflare.steamstatic.com/steam/apps/<app_id>/header.jpg` (không có trong bundle).

## Quy tắc cho phần web (bắt buộc)

1. **Code web nằm riêng** trong thư mục `web/` ở gốc repo (backend, frontend, Dockerfile nếu có). Không đặt vào
   `src/steam_rec/`.
2. **Không sửa code gốc** (`src/steam_rec/`, `configs/` ngoài `demo.yaml`, `scripts/colab/`, `tests/`). Chỉ import
   `steam_rec.serving.demo.Demo` và các helper config/store như ví dụ ở trên. Nếu thực sự cần API mới (ví dụ
   tìm game theo tên, phân trang), viết adapter trong `web/`. Nếu adapter không đủ thì mở issue/PR riêng để chủ dự án
   quyết định, không vá thẳng vào core.
3. **Dependency của web không đưa vào `[project].dependencies`.** Dùng dependency group riêng
   (`uv add --group web fastapi uvicorn ...`, chạy bằng `uv run --group web ...`) hoặc `package.json` riêng cho frontend.
4. **Không commit dữ liệu hay token**: không commit `data/`, bundle, `.env`, HF token. Dữ liệu chỉ lấy qua
   `fetch_bundle.py` và `fetch_stream.py`.
5. Phần web không được làm hỏng `uv run pytest` và `uv run ruff check src tests`.

## Dành cho chủ dự án: phát hành dữ liệu mới

Sau khi import một run mới (`uv run steam-rec import --bundle-dir data/inbox/<run_id>`):

```bash
conda run -n research python scripts/demo/publish_bundle.py <run_id>   # cần HF token có quyền ghi (env research đã có)
```

Lệnh này chỉ upload các tar part và manifest lên `bundles/<run_id>/`. Top-20 v4.1 phát hành qua
`scripts/demo/verify_stream.py` → `publish_stream.py` (xem `docs/streaming-kafka.md`), vào thư mục `replay/` của HF. Repo HF ở chế độ **public**: ai cũng tải được mà
không cần token. Vì vậy chỉ đưa lên artifacts phục vụ demo, không đưa silver/gold hay dữ liệu thô.
