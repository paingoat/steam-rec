# Web demo — bàn giao cho người làm web

> Đọc file này trước khi làm phần web. Phần web là **tạm thời**: nó chỉ là một lớp vỏ quanh demo offline.
> Thiết kế chính là pipeline batch trong `src/steam_rec/` (Bronze → Silver/Gold → model → top-K) và sẽ còn được scale tiếp.

## Tình hình hiện tại (2026-12-15, serving bundle v4.1)

- Web, CLI (`steam-rec demo`) và Kafka đọc **một** bundle: `serving/v4.1/` trên HF dataset **public**
  `paingoat/steam-rec-demo`, tải về `data/serving/v4.1/` bằng `scripts/demo/fetch_serving.py` (không cần token, kiểm
  SHA-256). Bundle thay cho hai nguồn cũ (bundle v2 ở `data/lake/` và top-20 v4.1 ở `data/replay/`).
- Một snapshot, một quy chuẩn: protocol B (fit train+val, ảnh chụp ngày 01/11/2022), cùng 100k user (view full của v4),
  catalog mở rộng 46.418 game (cột `indexed`; game lạnh = ngoài index CF), mask = mọi review trước 01/11/2022.
  Mọi list là top-20, **không có score**.
- **14 hệ** trong `manifest.json["models"]` (nhãn, nhóm, mô tả, ndcg@20 warm/full/cold protocol B khớp
  `reports/benchmark_v4.md`, hit-rate Kafka tham chiếu): hybrid `h1` (Fusion, mặc định); CF `sasrec`, `ease`,
  `ials`, `two_tower`; content (gợi ý được game mới) `cb_ext`, `cb_emb_ext`, `two_tower_cold_fx`, `two_tower_cold`;
  popularity `pop_recent_ext`, `pop_recent`; legacy Spark `als_spark`, `cb_tfidf`, `popularity_all`.
  **Thêm model = export lại bundle + manifest**, web không cần sửa (dropdown đọc `GET /api/models`).

  | File trong `data/serving/v4.1/` | Nội dung |
  |---|---|
  | `manifest.json` | version, run_id, protocol, registry model, SHA-256, `reference_hit_rate` |
  | `users.parquet` | 100k `user_id` có top-K (thứ tự chung) |
  | `topk/<model>.parquet` | `user_id, app_id, rank, model`, mỗi hệ một file (nạp lười) |
  | `catalog.parquet` | 46.418 game: `app_id, item_idx, title, rating, positive_ratio, price_final, tags, genres, indexed, avail` |
  | `cb_x_tag.npz`, `cb_tag_idf.npy`, `cb_tag_vocab.json` | TF-IDF tag (+ `g_*` genre, `c_*` category) trên catalog mở rộng |
  | `popularity.parquet` | `pop_all` (trước 01/11/2022), `pop_30d` (30 ngày trước đó) |

- Silver/Gold full và checkpoint nằm trên Google Drive của chủ dự án. Web **không cần** phần này.

## Setup (một lần)

```bash
uv sync --group web                                                   # Python 3.13, giống pipeline
uv run --with huggingface_hub python scripts/demo/fetch_serving.py    # bundle -> verify SHA-256 -> data/serving/v4.1
uv run steam-rec demo --env demo --user-id 671                        # kiểm tra nhanh: Fusion (mặc định)
uv run steam-rec demo --env demo --user-id 671 --model als_spark -k 20   # bất kỳ hệ nào trong manifest
uv run steam-rec demo --env demo --tags "RPG,Open World" -k 5         # cold-start theo tag (có game mới)
```

Web demo (Next.js + FastAPI) nằm ở `web/`; cách chạy xem `web/README.md`. Thiếu `data/serving/v4.1/` thì `open_demo`
quay về đường cũ (deprecated: `fetch_bundle.py` + `fetch_stream.py`).

## Dùng demo trong web

Gọi như một thư viện, **khởi tạo một lần khi app start** (khoảng 1 s: manifest, user, catalog, CB tag; top-K của từng hệ
chỉ đọc khi được hỏi lần đầu, khoảng 8 MB/hệ, giữ tối đa `STEAM_REC_TOPK_CACHE` hệ, mặc định 6):

```python
from steam_rec.serving.bundle import ServingDemo

demo = ServingDemo(k=20)                    # data/serving/v4.1; k ≤ 20
demo.models, demo.default_model             # thứ tự của manifest, "h1" đứng đầu
demo.for_user(671)                          # hệ mặc định; ~1 ms sau lần nạp đầu của hệ đó
demo.for_user(671, model="als_spark")       # bất kỳ hệ nào trong demo.models
demo.for_user(123, exclude_app_ids=[730])   # user lạ: fallback popularity 30 ngày (có game mới), bỏ game đã review
demo.for_new_user(["RPG", "g_action"])      # cold-start theo tag/genre trên catalog mở rộng
demo.bundle.info("h1")                      # mục registry: label, group, description, offline_test_B, hit_rate
```

Output là `dict` như trước: `mode` (`precomputed:<model>`, `fallback:popularity (history-masked|no history)`,
`cold-start:tags`, `fallback:popularity (no known tags)`), `items` (`rank, app_id, title, score, rating, tags (≤5),
source, indexed`), `user_id`, `run_id`, `unknown_tags`. `source` là tên hệ, hoặc `pop_recent_ext-backfill` khi list
ngắn hơn `k` (exclude, hoặc hệ content có ít ứng viên). `indexed=False`: game mới ngoài index CF (badge "New release").

API của backend (`web/backend/main.py`): `GET /api/models` (registry), `GET /api/recommend/{user_id}?model=&exclude=
&rerank=`, `POST /api/events` + `GET/DELETE /api/users/{id}/events` (re-ranking theo rule, xem
`web/backend/rerank.py`), `GET /api/games`, `/api/games/{id}`, `/api/games/{id}/similar`, `/api/tags`, `/api/genres`,
`/api/health`. Mỗi game của `/api/recommend/{user_id}` có thêm `reason` và `hit` (xem mục "Lý do gợi ý và thẻ trúng").

### "More Like X" và lịch sử chơi

- `history.parquet` của bundle: review của user trước 01/11/2022 (có giờ chơi). Trang `/history` (menu tài khoản ở góc
  trên bên phải → "View play history" / "Most played games") liệt kê theo ngày hoặc theo giờ chơi.
- Dưới top-20 của Discover có 2 hàng kiểu Steam "More Like X" (trước là "Because You Played X"; đổi tên để khác dòng
  lý do trên từng thẻ top-20): X = game chơi nhiều giờ nhất (ưu tiên review tích cực) và X = review
  tích cực gần nhất (khác game thứ nhất). Gợi ý = 12 hàng xóm EASE của X (`item_neighbors.parquet`), bỏ game user đã
  review; X là game lạnh hoặc thiếu hàng xóm thì bù bằng tag (`source = cb-tags`). API: `GET /api/because/{user_id}`,
  `GET /api/users/{user_id}/history?sort=recent|hours`; thư viện: `ServingDemo.because`, `ServingDemo.history`.
- Đánh giá offline trên replay (`uv run python -m streaming.because_eval`, `reports/v4/because_eval.json`): hit-rate
  hàng "chơi nhiều nhất" 0.0582, hàng "review tích cực gần nhất" 0.0572, gộp 2 hàng (≤ 24 game) 0.1044, so với top-20
  Fusion 0.1692; 5.531 hit của 2 hàng không có trong top-20 Fusion.

### Lý do gợi ý, Recent Activity và thẻ trúng (chỉ ở `web/`)

Phần này nằm hoàn toàn trong `web/backend/main.py` và frontend, không cần export lại bundle.

- **Recent Activity**: đầu trang Discover hiện 8 game user review gần nhất (giờ chơi, thích/không thích), lấy từ
  `GET /api/users/{id}/history`, rồi tới thanh chọn model (dropdown + mô tả + chỉ số), rồi top-20.
- **`reason`** (hàm `explain`): lý do kiểu Steam cho từng game, suy ra **sau khi** đã có list, dựa trên độ tương đồng;
  không phải lý do bên trong model (SASRec/Fusion không tự giải thích). Thứ tự ưu tiên:
  1. `popular`: `source` bắt đầu bằng `pop` (hệ popularity, backfill).
  2. `played`: game nằm trong top-50 hàng xóm EASE (`item_neighbors.parquet`) của game user review **tích cực**;
     `games` = tối đa 3 game đó, chơi nhiều giờ nhất trước.
  3. `tags`: không có hàng xóm thì chọn game đã thích chung nhiều tag nhất, cần ≥ 2 tag; `tags` = tối đa 3 tag chung.
  4. Không khớp thì không có `reason` (thẻ không hiện khung lý do). User không có lịch sử thì bỏ qua.

  `{"kind": "played"|"tags"|"popular", "games": [{"app_id", "title", "hours"}], "tags": [...]}`. Đo trên 100k user:
  `played` phủ 90,0% top-20 của Fusion (SASRec 82,2%, EASE 100%), `played` hoặc chung ≥ 3 tag phủ ~99,9%.
- **`hit`** (hàm `mark_hits`, "thẻ trúng"): game trong list mà user thật sự review **tích cực** sau ảnh chụp 01/11/2022
  (giai đoạn test, tới 31/12/2022), model không biết trước. Cùng định nghĩa "hit" với hit-rate tham chiếu
  (`docs/streaming-kafka.md` mục 4). `{"date": "YYYY-MM-DD", "hours": float}`. Nguồn: **`data/replay/replay_test.parquet`**
  (`fetch_serving.py` tải cùng bundle; đổi đường dẫn bằng `STEAM_REC_REPLAY`), nạp lười một lần, chỉ giữ 100k user demo.
  Thiếu file thì không có thẻ trúng (log cảnh báo), mọi thứ khác vẫn chạy. Trên giao diện: ruy băng vàng có ngôi sao
  vắt chéo góc thẻ, ánh vàng loang từ góc và mép vỡ thành ô vuông lấp lánh (`HitPixels`).
- Với Fusion, 23.567 / 100k user có ≥ 1 thẻ trúng (26.001 hit). User `625` (mẫu ở login) có 0 hit; `802717`, `7498875` có
  8/20 (nhưng `802717` trúng chủ yếu dòng "100 hidden …"), nên chọn user demo có hit trước khi trình bày.

### Re-ranking theo event mới (không phải model inference)

Nút "I just played this" / "Played, didn't like it" trên trang game → `POST /api/events` → topic Kafka **`steam.web.events`** (tách khỏi
`steam.reviews` của replay) → consumer nhẹ trong backend giữ 10 event gần nhất mỗi user → `/api/recommend` bỏ game vừa
chơi và sắp lại top-20 tính sẵn: điểm = 1/(60 + hạng) ± λ·(cos_tag(game, game vừa chơi) − trung bình của list), λ = 0.01
(`STEAM_REC_RERANK_LAMBDA`). Bật Kafka bằng `STEAM_REC_KAFKA=127.0.0.1:9094` (host) hoặc `kafka:9092` (container);
không có Kafka thì event giữ trong bộ nhớ và tính năng vẫn chạy. `STEAM_REC_RERANK_REVIEWS=1`: đọc thêm `steam.reviews`.
Topic `steam.web.events` được đọc từ đầu (log bền: backend khởi động lại vẫn có event; "Reset activity" ghi event
`clear`). Rule dùng chung ở `src/steam_rec/serving/rerank.py` (truy vấn TF-IDF 5 tag đầu của game vừa chơi).

Đánh giá offline trên replay (`uv run python -m streaming.rerank_eval`, Fusion, 153.695 review tích cực, 50.381 có review
trước đó của cùng user): hit@10 của list đóng băng 0.1082 → re-rank 0.1089 với λ = 0.01 (0.1089 với λ = 0.003,
0.1080 với λ = 0.03). Tăng nhỏ (+0,7%), không có khoảng tin cậy, và λ được xem trên chính replay này: rule chủ yếu
phục vụ trải nghiệm demo (bỏ game vừa chơi, đẩy game cùng thể loại lên), không thay cho retrain model.

## Quy tắc cho phần web (bắt buộc)

1. **Code web nằm riêng** trong thư mục `web/` ở gốc repo (backend, frontend, Dockerfile nếu có). Không đặt vào
   `src/steam_rec/`.
2. **Không sửa code gốc** (`src/steam_rec/`, `configs/` ngoài `demo.yaml`, `scripts/colab/`, `tests/`). Chỉ import
   `steam_rec.serving` (`ServingDemo`, `ServingBundle`, `open_demo`) và các helper config/store như ví dụ ở trên.
   Ngoại lệ do chủ dự án làm: loader `src/steam_rec/serving/` và stage export `v4-serving` thay đổi cùng bundle. Nếu thực sự cần API mới (ví dụ
   tìm game theo tên, phân trang), viết adapter trong `web/`. Nếu adapter không đủ thì mở issue/PR riêng để chủ dự án
   quyết định, không vá thẳng vào core.
3. **Dependency của web không đưa vào `[project].dependencies`.** Dùng dependency group riêng
   (`uv add --group web fastapi uvicorn ...`, chạy bằng `uv run --group web ...`) hoặc `package.json` riêng cho frontend.
4. **Không commit dữ liệu hay token**: không commit `data/`, bundle, `.env`, HF token. Dữ liệu chỉ lấy qua
   `fetch_serving.py`.
5. Phần web không được làm hỏng `uv run pytest` và `uv run ruff check src tests`.

## Dành cho chủ dự án: phát hành dữ liệu mới

Bundle được dựng trên Colab từ candidate protocol B đã lưu (không fit lại GPU), có gate ndcg khớp benchmark:

```bash
VER=v4 COLAB_GPU=cpu COLAB_HIGHMEM=1 PHASES="v4.serving" scripts/colab/overnight.sh   # -> data/inbox/serving/<run>-v41
scripts/local/guard.sh test -- uv run python scripts/demo/verify_serving.py data/inbox/serving/<run>-v41 \
    --expect data/replay/stream_manifest.json            # SHA, schema, hit-rate tham chiếu (hồi quy với bản cũ)
conda run -n research python scripts/demo/publish_serving.py data/inbox/serving/<run>-v41   # HF token có quyền ghi
```

Thêm một hệ: thêm mục vào `SERVING_V41` (`src/steam_rec/pipelines/serving_v41.py`) và candidate của nó, chạy lại
`v4.serving`, verify, publish. Repo HF ở chế độ **public**: chỉ đưa artifacts phục vụ demo, không đưa silver/gold.
