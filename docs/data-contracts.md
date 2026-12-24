# Data contracts — Steam Recommendation MVP

Status: **ĐÃ DUYỆT ở Gate 2 (2026-11-11)**: k-core 3/5, review tiêu cực → mask, split leave-last-out theo thời gian cho từng user, chạy full trên Colab. Các con số lấy từ `reports/eda/eda_summary.json`
(Bronze snapshot `bronze/kaggle/v28/20261111T020628Z`).

## Bronze (bất biến)
`s3://steam-rec/bronze/kaggle/v28/<ingest_run_id>/raw/{games.csv, games_metadata.json, users.csv, recommendations.csv}`,
kèm `_manifest.json` (size, SHA-256, ingested_at UTC, source URL). `_LATEST` trỏ tới snapshot hợp lệ.
Raw files không bao giờ bị sửa. Ingest lại mà checksum giống hệt thì không làm gì (no-op).

Header của cả 3 file CSV khớp đúng `steam_rec.common.schemas`. Không có giá trị null ở bất kỳ cột nào.

## Silver — `silver/<table>/dataset=v28/run=<run_id>/` (Parquet, zstd)

| Bảng | Grain / PK | Kiểu và chuẩn hóa | Data quality (fail ✖ / warn ⚠) |
|---|---|---|---|
| `games` | `app_id` | `date_release`→DATE; win/mac/linux/steam_deck BOOL; price DOUBLE; `rating` STRING | ✖ PK trùng hoặc null |
| `games_metadata` | `app_id` | `description` trim, rỗng→NULL; `tags` ARRAY<STRING>, rỗng→[] | ✖ app_id không có trong games; ⚠ % description rỗng, % không có tag |
| `game_catalog` | `app_id` | games ⟕ games_metadata (left join) | ✖ số dòng ≠ games |
| `users` | `user_id` | giữ nguyên; `products`/`reviews` chỉ là số liệu mô tả | ✖ PK trùng |
| `recommendations` | `review_id`; natural key (`user_id`,`app_id`) | `date`→DATE (không có giờ, coi là UTC); `hours` FLOAT ∈ [0, 1000] | ✖ review_id trùng, FK app_id/user_id hỏng, hours < 0; ⚠ hours = 0 |

- **Dedup:** (`user_id`,`app_id`) trùng thì giữ dòng có `date` mới nhất, tie-break bằng `review_id` lớn nhất (EDA: 21 cặp trùng).
- **Partition:** `recommendations` theo `year`, khoảng 13 giá trị từ 2010 đến 2022. **Không partition theo user_id.**
- **Kết quả DQ** ghi vào `artifacts/<run_id>/dq/silver_dq.json`. Có lỗi ✖ thì stage fail và không ghi `_SUCCESS`.

## Gold — `gold/<table>/dataset=v28/run=<run_id>/`

### Định nghĩa feedback (đề xuất)
- **Positive** = `is_recommended = true` (85.8% số review).
- **Confidence** = `1 + log1p(hours)`. Nguồn đã cap hours ở 1000, nên không cần cap thêm. `alpha` của ALS được tune riêng.
- **Giả định về `hours` (chốt 2026-11-25):** coi `hours` là số giờ chơi **tại thời điểm viết review** và dùng như tín hiệu tin cậy.
  Caveat đã biết: khoảng 2% review có `hours` > 24 giờ × số ngày từ ngày phát hành, tức một phần dữ liệu giống giờ chơi lúc crawl.
  Sẽ xem lại khi có `playtime_at_review` từ Steam API (backlog).
- **Negative review** không đưa vào ALS (implicit ALS không mô hình hóa được "ghét"). Chúng vẫn được giữ để:
  (a) mask khỏi candidate (không gợi ý lại game user đã review), (b) phân tích riêng.
  Ablation qua config: `negatives: mask | drop`.
- Review chỉ là một lát cắt hành vi: user review một game không có nghĩa là toàn bộ thư viện game của họ.
  Vì vậy metric đo khả năng dự đoán *review tích cực tiếp theo*, không đo "game sẽ chơi".

### Split (v2, 2026-11-25): mốc thời gian chung cho mọi user
Thay cho leave-last-out theo từng user ở v1. Leave-last-out làm rò rỉ thời gian giữa các user: model học review
"tương lai" của user khác.
- Chỉ tính trên positive. **train** = `date < split.t_val`; **val** = `[t_val, t_test)`; **test** = `date ≥ t_test`.
  Hai mốc là config `split.t_val` / `split.t_test`, do chủ dự án chọn từ `reports/eda_time_split.md`.
- **K-core (`gold.min_user_pos=3`, `gold.min_item_pos=5`) chỉ chạy trên train.** Id map của user/item lấy từ train-core.
- Target val/test là **mọi** positive trong cửa sổ, của user thuộc train-core, trên item thuộc train-core (warm).
  Số positive bị loại vì user hoặc item lạnh được ghi trong `stages/gold.json` (`metrics.kcore`).
- Eval user: mỗi split lấy mẫu tất định (hash theo seed), tối đa `eval.max_eval_users` user, dùng chung cho mọi model.
- **Mask** khi chấm một cửa sổ: mọi review (cả negative) có `date < cutoff` của cửa sổ đó.
  **Input** của model là lịch sử train. Model **fit một lần trên train**, nên khi test sẽ không dùng các tương tác
  trong cửa sổ val làm input; refit để ở backlog.
- **Chống leakage:** popularity, k-core, id map và ALS chỉ dùng train (`date < t_val`). IDF của CB chỉ dùng metadata.
  Có test cho trường hợp cắt chung cho mọi user (`tests/unit/test_splits_kcore.py`).

### Bảng Gold
Tên bảng và cột dưới đây khớp với code (`src/steam_rec/pipelines/gold.py`, `pipelines/modeling.py`).

| Bảng | Cột |
|---|---|
| `id_map_users` / `id_map_items` | `user_id`/`app_id` → `user_idx`/`item_idx` INT liên tục (ALS yêu cầu INT) |
| `interactions` | user_idx, item_idx, user_id, app_id, date, review_id, hours, confidence, split ∈ {train, val, test} (chỉ positive) |
| `history` | user_idx, item_idx, date, review_id, is_recommended: mọi review (cả negative khi `negatives: mask`) trên user/item của id map; chỉ dùng để mask candidate theo thời điểm |
| `eval_targets` | user_idx, split ∈ {val, test}, items array<int> (mọi target warm trong cửa sổ), cutoff_date; sample tất định theo seed, tối đa `eval.max_eval_users`/split |
| `demo_users` | user_idx: user ngoài eval được precompute top-K cho demo |
| `artifacts/<run_id>/topk` | user_id, app_id, rank, score, model, run_id (kèm `catalog`, `topk_users` cho demo). Top-K v2 (`als`, `cb`, `popularity`): deprecated; web, CLI và Kafka đọc serving bundle v4.1 (mục cuối), nơi 3 model này đã chạy lại theo protocol B |

Vector CB (TF-IDF tags ⊕ description) không lưu thành bảng Gold. Chúng được tính trong stage train và lưu ở
`artifacts/<run_id>/models/` (`cb_item_knn.npz`, `cb_x_tag.npz`, `cb_tag_idf.npy`, `cb_tag_vocab.json`).

### Metric
Mỗi user có nhiều target. Recall@K = |top-K ∩ rel| / min(K, |rel|).
NDCG@K có IDCG tính trên min(K, |rel|) vị trí. Ngoài ra có catalog coverage@K và eligible-user coverage@K.
Tune trên val, chạy test **một lần**.

Từ v3 có thêm protocol A/B. Từ v4 có thêm ba view và khoảng tin cậy (định nghĩa ở mục "Đánh giá v4" bên dưới):
- **Protocol A:** fit trên train, chấm val và test. **Protocol B:** refit trên train+val, chấm test (bảng chính).
- **Khoảng tin cậy:** Poisson bootstrap 1000 lần theo user. Δ giữa hai hệ là paired bootstrap trên cùng các lần lấy mẫu
  (`src/steam_rec/evaluation/bootstrap.py`).

## Artifact v3 (`src/steam_rec/pipelines/modeling_v3.py`)

Cùng protocol với v2 (split, eval user, mask), thêm model GPU. Mọi thứ nằm dưới `artifacts/<run_id>/v3/`:

| Đường dẫn | Nội dung |
|---|---|
| `inputs/inter`, `inputs/eval_<split>`, `inputs/items`, `inputs/meta.json` | tương tác positive train + val (từ Gold `interactions`), target + mask theo split, metadata item, số lượng |
| `selection/<model>.json` | cấu hình được chọn trên val |
| `topk/<model>_<key>_testA.npy` | top-K test (protocol A) của cấu hình được chọn |
| `test/<model>.json` | metric test A/B |
| `cb_emb/item_emb.npy` | embedding MiniLM của game |

## Đánh giá v4 (`src/steam_rec/pipelines/eval_v4.py`)

Chạy trên lake của run v3. Định nghĩa được chốt trước khi xem test:
- **Item được index** = item index của Gold (k-core train). **Item lạnh** = game trong catalog nằm ngoài index nhưng
  đã có trước cutoff của split (`avail = min(ngày phát hành, review đầu tiên)`). Item lạnh được nối sau item được index
  (`item_idx` từ `n_items` trở đi): đó là **không gian item mở rộng**. `new` = chưa có review tích cực trước t_val,
  còn lại là `tail`.
- **Target** = review tích cực trong cửa sổ, trên không gian mở rộng. Item chưa có ở cutoff thì bỏ (có đếm).
  **Mask** = mọi game user đã review trước cutoff.
- **View** (cùng quy tắc lấy mẫu hash của Gold): *warm* = user có ≥ 1 target warm (test: đúng 100k eval user của v2/v3),
  chỉ tính target warm; *full* = user có ≥ 1 target, mọi target; *cold* = user có ≥ 1 target lạnh, chỉ tính target lạnh.
- Hybrid được chọn trên val, protocol A: max val full ndcg@20 với điều kiện val warm ≥ 0,98 × SASRec.

Artifact dưới `artifacts/<run_id>/v4/`:

| Đường dẫn | Nội dung |
|---|---|
| `inputs/items` | `item_idx, app_id, avail, cold` + metadata, trên không gian mở rộng |
| `inputs/daily` | `item_idx, day, n`: số review tích cực theo ngày của mọi user trên không gian mở rộng (cho `pop_recent_ext` và các hybrid H6 của benchmark v4) |
| `inputs/eval_<split>`, `inputs/meta.json` | target + mask theo view và split, số lượng |
| `cand/<model>_<A\|B>_<split>.npz` | candidate: top-50 item được index và (với model content) top-20 item lạnh, kèm score; hybrid và report chỉ đọc file này |
| `fit/<model>_<proto>.json`, `weights/<model>_<proto>.pt` | thông tin fit; weight torch (SASRec, Two-Tower), SHA-256 ghi ở `weights/<model>_B.json` |
| `rescore.json`, `hybrid_val.json`, `report/{metrics.json, benchmark_v4.md}` | kiểm tra chấm lại, kết quả chọn hybrid, report |

## Top-20 v4.1 cho streaming và demo (`artifacts/<run_id>/stream_v4/`), cũ: thay bằng serving bundle (mục cuối)

Stage `v4-stream` (`run_v4_stream`) dựng lại top-20 của 4 hệ từ candidate protocol B, không fit lại, và kiểm tra
ndcg@20 khớp report trước khi ghi. Sau đó `scripts/demo/verify_stream.py` tính đáp án hit-rate, `publish_stream.py`
đưa lên HF (`replay/`), `scripts/demo/fetch_stream.py` tải về `data/replay/`.

| File | Cột / nội dung |
|---|---|
| `topk_stream.parquet` | `user_id int64, app_id int32, rank int16 (1..20), model string, run_id string`; `model` ∈ {`sasrec`, `ease`, `pop_recent_ext`, `h1`}; 100k user × 20 × 4 = 8M dòng (file cũ trên HF có thêm `h1_new_hot`, 10M dòng); **không có score** |
| `catalog.parquet` | `app_id, title, rating, positive_ratio, price_final, tags, indexed`: 46.418 game của không gian mở rộng, `indexed = false` là game lạnh |
| `stream_manifest.json` | run_id, protocol, metric offline từng hệ, SHA-256, `reference_hit_rate` (đáp án streaming) |

Schema chi tiết và đáp án: `docs/streaming-kafka.md` (mục 3, 4).

## Serving bundle v4.1 (`artifacts/<run_id>/serving_v41/`), thay cho `stream_v4` và bundle v2 khi phục vụ

Stage `v4-serving` (`src/steam_rec/pipelines/serving_v41.py`) dựng top-20 của mọi hệ trong registry `SERVING_V41` từ
candidate protocol B test (`v4/cand/<model>_B_test.npz`, gồm cả 3 model legacy của stage `v4-legacy`), không fit lại.
Gate: ndcg@20 warm/full/cold của từng hệ khớp `v4/report/metrics.json["B"]` (≤ 1e-5), thiếu hệ nào thì dừng.
Sau đó `verify_serving.py` (SHA, schema, user, hit-rate tham chiếu) → `publish_serving.py` (HF `serving/v4.1/`) →
`fetch_serving.py` (`data/serving/v4.1/`). Web, CLI demo và Kafka cùng đọc bundle này.

| File | Cột / nội dung |
|---|---|
| `manifest.json` | `version, run_id, git_commit, k, cutoff, protocol, n_users, default_model, groups`; `models[m]`: `label, group, default, order, description, file, kafka, rows, users, cold_share, offline_test_B {warm, full, cold, recall@20_full}, gate_ok, source, hit_rate`; `files[path] {sha256, bytes}`; `reference_hit_rate` (giống `stream_manifest.json`) |
| `users.parquet` | `user_id int64`, 100k user của view full (test), đã sắp: thứ tự hàng chung khi nạp |
| `topk/<model>.parquet` | `user_id int64, app_id int32, rank int16 (1..20), model string`; một file mỗi hệ, **không có score**; list ngắn hơn 20 khi model có ít ứng viên (CB) |
| `catalog.parquet` | `app_id, item_idx (0..46.417, không gian mở rộng), title, rating, positive_ratio, price_final, tags, genres, categories, indexed, avail` |
| `cb_x_tag.npz`, `cb_tag_idf.npy`, `cb_tag_vocab.json` | TF-IDF nhị phân của token tag (+ `g_<genre>`, `c_<category>`, chuẩn hoá như CB v2), IDF kiểu Spark, hàng L2; hàng = `item_idx` |
| `popularity.parquet` | `app_id, pop_all` (review tích cực trước t_test), `pop_30d` (30 ngày trước t_test, cùng luật `pop_recent_ext`) |
| `history.parquet` | `user_id, app_id, date (YYYY-MM-DD), is_recommended, hours`: mọi review (cả tiêu cực) của 100k user trước t_test, từ Silver `recommendations`, game thuộc catalog mở rộng; 1.368.817 dòng. Nguồn của trang lịch sử và của X trong "Because you played X" |
| `item_neighbors.parquet` | `app_id, neighbor_app_id, rank (1..50), score`: 50 hàng xóm tốt nhất theo trọng số EASE B[i, j] (protocol B, λ = 300, cùng model trong Fusion) của mỗi game trong index (30.715 game, 1.535.750 dòng). Gate: chấm lại view warm bằng B phải ra ndcg@20 EASE của report (0.070268, khớp). Manifest: mục `because` |

Model legacy (`v4-legacy`, `src/steam_rec/pipelines/eval_v4_legacy.py`): `popularity_all` (đếm train+val), `cb_tfidf`
(kNN TF-IDF v2 × lịch sử train+val), `als_spark` (Spark ALS refit train+val, cấu hình chọn ở v2). Cùng user, mask,
catalog index, K với v4. Gate: view warm khớp `metrics/test_refit.json` của v3 (popularity, CB ≤ 1e-5; ALS ≤ 0,002).
