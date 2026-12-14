# Kế hoạch: Serving Bundle v4.1 thống nhất, model legacy theo protocol B, web động, re-ranking từ Kafka

Lập ngày 14/12/2026. Bản nháp để chủ dự án duyệt, chưa commit.

## 0. Hiện trạng (đã kiểm tra trong code, report và web đang chạy)

| Điểm | Thực tế |
|---|---|
| Candidate protocol B test | Đã có trên Drive cho **10 model đơn** (`v4/cand/<model>_B_test.npz`: sasrec, ease, ials, two_tower, two_tower_cold, two_tower_cold_fx, cb_ext, cb_emb_ext, pop_recent, pop_recent_ext), top-50 warm + top-20 lạnh kèm score, cho **180.636 user** (hợp của view warm/full/cold). Export thêm model **không cần train lại**, chỉ dựng lại từ candidate như `v4-stream` (8,5 s). |
| Export hiện tại | `eval_v4.run_v4_stream` chỉ xuất 5 hệ (`STREAM_V4`), 100k user của view full, top-20, file long 10M dòng (13 MB), gate ndcg khớp `metrics.json` với sai số 1e-5. |
| Model legacy trong run v3full | `reports/v3/test_refit.json` đã có protocol B trên **view warm** (đúng 100k user v3 = view warm v4): popularity 0.023733, cb 0.020491, als 0.0581. Chưa có view full/cold, và **không còn top-K hay model ALS refit** (`run_refit` chỉ lưu metrics). |
| Web | Backend: `Model = Literal[...]` 5 hệ. Frontend: `types.ts`, `api.ts` (MODELS), `discover/page.tsx` (MODEL_TAB), `about/page.tsx` + `lib/report.ts` (bảng số hardcode), `mock.ts`. Similar Titles và Browse by Tags dùng CB tag v2 (30.715 game, không gợi ý được game mới). |
| RAM backend | Đo lúc chạy: **874 MB RSS** với 5 hệ (catalog v2 + top-K v4.1 + pandas). Thêm 10 hệ theo cách nạp hiện tại sẽ lên khoảng 1,5–2 GB. |
| Kafka | `stream_job.py` đọc cứng `data/replay/topk_stream.parquet`, gom `(user, model) → recs`; dashboard và `check_reference.py` lấy danh sách model từ manifest. |
| Colab | Profile `quan`: 152,86 CU, không có session nào. `v4.stream` trên CPU high-mem tốn < 0,05 CU cho khoảng 13 phút. |

Web hiện tại hoạt động bình thường (đã mở bằng Chrome: Discover 5 tab, About, trang game, ảnh tải được).

## 1. Đánh giá đề xuất

Đúng và khả thi:
- 4 điểm yếu của bundle là đúng. Riêng điểm "v2 mask cả game review trong test" đúng theo code: `run_recommend` v2 mask toàn bộ lịch sử.
- Hướng dùng một bundle, một manifest và frontend lấy danh sách model từ API là đúng. Chi phí thấp vì candidate đã có sẵn.
- Ý "nạp top-K theo model khi cần" là cần thiết (xem RAM ở trên).

Nên chỉnh:
1. **`topk.parquet` một file → mỗi model một file** `topk/<model>.parquet`, cùng thứ tự user theo `users.parquet`. Web nạp lười từng model thành ma trận `int32 [100k, 20]`, khoảng 8 MB/model, có LRU. Spark đọc được cả thư mục `topk/`.
2. **`item_mapping.parquet` gộp vào `catalog.parquet`** (thêm cột `item_idx` mở rộng 0..46.417, `genres`). Bớt một file và không bao giờ lệch nhau.
3. **CB tag dựng trên 46.418 game** (catalog mở rộng), không phải 30.715 như v2. Khi đó "Similar Titles" và "Browse by Tags" mới gợi ý được game mới. Giữ cách chuẩn hoá token của v2 (`g_` cho genre) để `/api/genres` không phải đổi.
4. **Popularity fallback cho user mới nên là popularity 30 ngày trên catalog mở rộng** (giống `pop_recent_ext`), không phải popularity toàn thời gian. Popularity toàn thời gian chỉ giữ làm model legacy `popularity_all`.
5. **"Huấn luyện lại" legacy thực chất chỉ có ALS:**
   - Popularity chỉ là phép đếm.
   - Ma trận kNN của CB TF-IDF không phụ thuộc tương tác, nên đã có sẵn trong run v3full. Chỉ cần chấm lại với lịch sử train+val.
   - Kết quả đoán trước: cả 3 model có cold = 0 theo định nghĩa, full ≈ 0,85 × warm. Giá trị của chúng là để so sánh, không phải để phục vụ.
   - iALS (GPU) đã có trong v4 và tương đương Spark ALS (B warm 0,0594 so với 0,0581).
6. **Event từ web phải đi vào topic riêng** (`steam.web.events`), không đi vào `steam.reviews`. Nếu không, hit-rate tham chiếu của replay bị lệch.
7. **Re-ranking không cần Spark:** chỉ cần một consumer nhẹ trong backend web. Spark Structured Streaming vẫn chỉ đo hit-rate trên list đóng băng. List sau re-rank được đánh giá riêng (tuỳ chọn, xem T7).
8. **Tập user phục vụ: giữ 100k user của view full** (giống Kafka, có hit-rate tham chiếu). Có thể mở ra hợp 180.636 user, nhưng khi đó mẫu số hit-rate thay đổi và phải giải thích lại. Đề xuất giữ 100k.
9. **Vướng quy tắc trong `CLAUDE.md`:** "web và streaming không sửa `src/steam_rec/`". Kế hoạch phải sửa core: stage export, stage legacy, và loader serving dùng chung cho web, CLI và Kafka. Chủ dự án là người yêu cầu nên coi như được phép, nhưng phải cập nhật lại quy tắc trong `CLAUDE.md` và `docs/web-demo.md` cùng PR.
10. **Colab: skill `/colab-cli` và quy tắc project có chỗ khác nhau.** Skill chạy job tách rời và dùng keepalive; project bắt chạy foreground.
    - Job lần này ngắn (≤ 1 giờ, CPU), nên dùng `scripts/colab/overnight.sh` (foreground `exec`, trần CU, tự dừng VM) với profile `quan`.
    - Vẫn theo quy tắc an toàn của skill: báo giá, `colab sessions` trước và sau, stop VM, `.local/HANDOFF.md`.
    - Không cần keepalive hay detached.

## 2. Thiết kế Serving Bundle v4.1

```
serving/v4.1/                       (HF: paingoat/steam-rec-demo/serving/v4.1/, local: data/serving/v4.1/)
  manifest.json                     version, run_id, git_commit, protocol, cutoff 2022-11-01, n_users, K=20,
                                    models{...}, files{sha256, bytes}, reference_hit_rate{...}
  users.parquet                     user_id int64, 100.000 dòng đã sắp: thứ tự dòng chung cho mọi top-K
  topk/<model>.parquet              user_id, app_id, rank, model (≈2,6 MB/model, zstd); 15 model ≈ 40 MB
  catalog.parquet                   46.418 game: app_id, item_idx, title, rating, positive_ratio, price_final,
                                    tags, genres, indexed, avail
  cb_x_tag.npz / cb_tag_idf.npy / cb_tag_vocab.json   TF-IDF tag+genre trên 46.418 game (hàng = item_idx)
  popularity.parquet                app_id, pop_all (train+val), pop_30d (30 ngày trước t_test), mở rộng
```

Mỗi model trong `manifest.models` có cấu trúc như sau. Thêm model mới chỉ cần thêm một mục registry rồi chạy lại
stage, web tự hiện:

```json
"h1": {"label": "H1 · SASRec + 0.25·EASE", "group": "hybrid", "default": true, "order": 0,
       "description": "...", "file": "topk/h1.parquet", "users": 100000, "cold_share": 0.0,
       "offline_test_B": {"warm": 0.100362, "full": 0.085528, "cold": 0.0, "recall@20_full": 0.1884},
       "source": "v4/cand/{sasrec,ease}_B_test.npz, RRF 1.0/0.25", "kafka": true}
```

Danh sách 15 hệ:

| Nhóm | Model |
|---|---|
| hybrid | `h1` (mặc định), `h1_new_hot` |
| sequential/CF | `sasrec`, `ease`, `ials`, `two_tower` |
| content, game lạnh | `cb_ext`, `cb_emb_ext`, `two_tower_cold_fx`, `two_tower_cold` |
| popularity | `pop_recent_ext`, `pop_recent` |
| legacy Spark (mới) | `als_spark`, `cb_tfidf`, `popularity_all` |

## 3. Các task

### T1. Stage `v4-legacy`: Spark ALS, CB TF-IDF, popularity toàn thời gian theo protocol B (Colab CPU high-mem)
- **Code:** `src/steam_rec/pipelines/eval_v4_legacy.py` + đăng ký stage trong `runner`/`cli`, phase `v4.legacy` trong
  `overnight.sh`.
- **Cách làm:** dùng cùng user (180.636 user hợp của `eval_test`), cùng mask (mọi review trước 01/11/2022), cùng catalog
  index và K của v4. Kết quả ghi đúng định dạng candidate `v4/cand/<m>_B_test.npz` qua `candidates()`, nên report và
  export đối xử như mọi model khác.
  - `popularity_all`: `fit_popularity(ctx, n_items, ("train","val"))`.
  - `cb_tfidf`: `models/cb_item_knn.npz` của run v3full × lịch sử train+val lấy bằng `scoring.user_inputs` (đúng hàm
    v3 dùng). Score 0 → −inf như v2.
  - `als_spark`: `fit_als(..., ("train","val"))` với `selection.json["als"]` của v3full. Lấy user factor của 180k user
    và item factor rồi chấm bằng numpy. Một lần fit khoảng 22–30 phút trên 8 nhân. Cố định `STEAM_REC_ALS_BLOCKS` bằng
    giá trị của lần v3 nếu tìm được trong log.
- **Gate:** view warm phải khớp `reports/v3/test_refit.json`.
  - popularity và cb: |Δ ndcg@20| ≤ 1e-5.
  - ALS: ≤ 0,002 (Spark ALS không tất định; lệch thì ghi lại, không dừng).
- **Report:** thêm 3 model vào `V4_MODELS` (chỉ có B) và chạy lại `v4-report`.
  - Gate phụ: mọi dòng cũ của `metrics.json` phải giữ nguyên.
  - `benchmark_v4.md` có thêm 3 dòng legacy kèm CI bootstrap và Δ so với SASRec.

### T2. Stage `v4-serving`: export bundle thống nhất (numpy, cùng VM với T1)
- Tổng quát hoá `stream_systems` thành registry `SERVING_V41`. Mỗi mục là `own_top(cand)` hoặc một hybrid đã có
  (`base_list`, `apply_hybrid`).
- Dựng 15 hệ cho 100k user của view full, rồi qua **gate**: ndcg@20 warm/full/cold của từng hệ khớp
  `metrics.json["B"]` với sai số 1e-5. Legacy so với kết quả của T1.
- Ghi các file ở mục 2: catalog mở rộng có `item_idx` và `genres`, CB tag mở rộng (token giống v2), popularity.
- Giữ `v4-stream` làm alias để tái lập bản cũ.
- **Test local** trên fixture: `STEAM_REC_V4_DRY` và unit test cho registry, layout file và `users` thẳng hàng.

### T3. Kiểm tra bundle, hit-rate tham chiếu, phát hành (local)
- `scripts/demo/verify_serving.py`, viết lại từ `verify_stream.py`:
  - kiểm tra SHA-256, schema, mỗi model đủ 100k user, rank 1..20 không trùng;
  - tính `reference_hit_rate` cho cả 15 hệ trên `replay_test.parquet` (13 MB, pandas, khoảng 1 phút).
- **Gate hồi quy:** 5 hệ cũ phải ra đúng 0,1638 / 0,1269 / 0,1692 / 0,1165 / 0,1974.
- `publish_serving.py` lên `serving/v4.1/` trên HF và `fetch_serving.py` có kiểm tra SHA.
  - **Hỏi chủ dự án trước khi publish**, vì repo HF là public.
  - Giữ `replay/` và `bundles/` cũ một thời gian để không làm hỏng người đang dùng.

### T4. Loader serving dùng chung (`src/steam_rec/serving/`)
- `ServingBundle`:
  - Lúc khởi tạo chỉ đọc manifest, `users` (0,8 MB), catalog và CB tag.
  - `topk(model)` nạp lười từng file thành `int32 [n_users, K]`, có LRU (`STEAM_REC_TOPK_CACHE`, mặc định 6 model) và lock.
  - Tra một user = `searchsorted`.
- `Demo` dùng `ServingBundle` và bỏ phụ thuộc bundle v2.
  - `models` và `default_model` lấy từ manifest.
  - Fallback: `pop_30d` mở rộng, có mask.
  - `for_new_user` và similar dùng CB tag mở rộng.
- CLI `steam-rec demo --model <bất kỳ model trong manifest>`. Cập nhật `tests/unit/test_demo.py`.
- Mục tiêu RAM backend ≤ 450 MB khi nạp 6 model (đo lại bằng RSS).

### T5. API động và dropdown chọn model (web)
- **Backend:**
  - `GET /api/models` trả label, nhóm, mô tả, mặc định, ndcg warm/full/cold, hit-rate tham chiếu, cold share.
  - `model: str` kiểm theo manifest; sai thì trả 404 kèm danh sách model hợp lệ.
  - `/api/health` giữ trường `models`.
- **Frontend:**
  - `Model = string` và thêm `ModelInfo`. `api.ts` thêm `getModels()` (cache theo `run_id`).
  - `discover/page.tsx`: thay 5 tab bằng component client `ModelPicker`, dropdown chia nhóm theo `group`, chọn thì đổi `?model=`. Bên dưới có thẻ nhỏ ghi mô tả, ndcg full, hit-rate và cảnh báo "legacy: không gợi ý game mới".
  - About: bảng kết quả sinh từ `/api/models`, bỏ số hardcode trong `report.ts`; phần lời giữ nguyên. Cập nhật `mock.ts`.
- **Kiểm thử:** `npm run lint && npm run build`, `uv run pytest`, `ruff`, rồi **kiểm tra bằng Chrome** (mục 5).

### T6. Kafka theo bundle mới
- `stream_job.py` đọc thư mục `topk/` (lọc `kafka: true`, mặc định mọi model). `dashboard.py` và `check_reference.py`
  đọc `data/serving/v4.1/manifest.json`.
- Chạy E2E Docker local: producer + `stream_job --once` + `check_reference`. Kết quả phải **khớp tuyệt đối** cho cả 15 hệ,
  và 5 hệ cũ giữ nguyên số.
- RAM driver: đã đo 1,5 GB với 5 hệ. Nếu 15 hệ không vừa thì chỉ bật `kafka: true` cho khoảng 8 hệ (5 cũ + 3 legacy).
  Không bật `kafka-ui` cùng lúc.

### T7. Re-ranking theo rule khi có event mới (không phải model inference)
- **Luồng:**
  - Nút "I just played this" trên trang game gọi `POST /api/events` (adapter web), ghi vào topic **`steam.web.events`**.
  - Consumer nhẹ (`confluent-kafka`, group `web-rerank`, thread nền trong backend) đọc `steam.web.events`, và tuỳ chọn cả `steam.reviews`.
  - Consumer giữ N event gần nhất của mỗi user trong bộ nhớ, có giới hạn.
  - Không có Kafka (biến `STEAM_REC_KAFKA` trống) thì tắt tính năng, web vẫn chạy.
- **Rule** áp lên top-20 tính sẵn khi gọi `/api/recommend` (mặc định `rerank=1`):
  1. Loại game user vừa review hoặc chơi.
  2. Event tích cực trên game g: score = 1/(60+rank) + λ·cos_tag(item, g). λ nhỏ để chỉ đổi thứ tự trong top-20, ví dụ vừa chơi CS2 thì game FPS trong list lên trên.
  3. Event tiêu cực: hạ các game rất giống g.
  4. Thiếu thì backfill từ `pop_recent_ext`.
- **API** trả thêm khối `rerank` (event đã dùng, game bị loại, game lên/xuống hạng). UI có badge "Updated from your latest
  activity: CS2" và mũi tên đổi hạng.
- **Đánh giá (tuỳ chọn):** mô phỏng trên replay, so hit@10 của list đóng băng với list đã re-rank bằng các event trước
  đó. Việc này cho biết rule có giúp thật hay không. Chạy local bằng pandas.
- **Infra:** thêm topic vào `kafka-init` và `docs/infra-contract.md`. Container `web-backend` cần vào network `steam-rec-net`.

### T8. Tài liệu và dọn dẹp
- Cập nhật `CLAUDE.md` (mục web, streaming, quy tắc sửa core, `fetch_serving.py`), `docs/web-demo.md`,
  `docs/streaming-kafka.md`, `docs/data-contracts.md`, `docs/infra-contract.md`, `docs/runlog-v4.md` (mục chạy mới),
  `reports/benchmark_v4.md` và `reports/v4-tom-tat.md` (dòng legacy).
- `fetch_bundle.py` và v2 `legacy_models` ghi là deprecated.

## 4. Chạy Colab (profile `quan`, theo `/colab-cli` + `overnight.sh`)

| Bước | Máy | Thời gian | CU |
|---|---|---|---|
| Dry run 2k user (`STEAM_REC_V4_DRY=1`): legacy + serving | CPU high-mem | ~20 phút (restore Drive ~10 phút) | ~0,1 |
| Full: `v4.legacy` (ALS refit ~30 phút) → `v4.report` (force) → `v4.serving` | CPU high-mem | ~60–75 phút | ~0,2–0,3 |
| Dự phòng (VM bị thu hồi, chạy lại) | | | ~0,5 |
| **Tổng** | | **~1,5–2 giờ** | **≤ 1 CU** (trần `V4_CU_CAP=2`) |

- Không cần GPU: mọi model GPU đã có candidate.
- Theo dõi: Cron mỗi **10 phút** (log orchestrator, log phase, `colab-as quan usage`, thêm một dòng vào
  `docs/runlog-v4.md`) và Monitor bắt lỗi ngay.
- Có thể cần Drive OAuth/2FA trên điện thoại.
- Tải về chỉ bundle (khoảng 45 MB) và report. Dừng VM và xác nhận `sessions` trống.

## 5. Kiểm tra web sau khi sửa (Chrome, bắt buộc)
- Dropdown hiện đủ 15 hệ theo nhóm, mặc định H1. Mỗi hệ mở được, `mode`/`run` đúng, mô tả và số liệu khớp manifest.
- `h1_new_hot`, `pop_recent_ext` và `cb_ext` có badge "New release". Legacy không có game lạnh.
- User lạ → fallback popularity 30 ngày. Similar Titles và Browse by Tags hiện được game mới.
- About: bảng sinh từ API, số khớp `benchmark_v4.md`.
- Re-rank: bấm "I just played" ở game FPS → Discover trong ≤ 2 s bỏ game đó và đưa game FPS lên, badge hiển thị đúng.
  Tắt Kafka → web vẫn chạy.
- RSS backend trước/sau và thời gian đổi model lần đầu/lần sau (mục tiêu < 200 ms / < 10 ms).

## 6. Rủi ro
- ALS refit lệch v3 quá 0,002 (Spark không tất định, khác số block): ghi lại, dùng số mới cho view full và nêu rõ.
- Driver Spark của Kafka thiếu RAM với 15 hệ: dùng `kafka: true` cho một tập con.
- Đổi đường dẫn HF làm hỏng bản đang dùng: phát hành ở prefix mới, giữ prefix cũ.
- Máy local 16 GB: không chạy Kafka E2E, web dev và pytest cùng lúc (dùng `guard.sh`).

## 7. General view

**Ý chính:**
- Không cần train lại model GPU nào: candidate B test của 10 model đã nằm trên Drive.
- Một lần chạy Colab CPU khoảng 1,5 giờ, **≤ 1 CU**. Lần chạy này refit Spark ALS, chấm lại CB TF-IDF và popularity
  toàn thời gian theo protocol B, rồi xuất một bundle 15 hệ (mỗi model một file, khoảng 45 MB) có gate ndcg khớp
  benchmark.
- Local: verify, tính hit-rate tham chiếu cho 15 hệ (5 hệ cũ phải ra đúng số cũ) và chạy E2E Kafka.
- Web: chuyển sang loader nạp lười từng model, API `/api/models` và dropdown. RAM dự kiến giảm từ 874 MB xuống khoảng
  400 MB. Thêm model sau này chỉ cần export rồi cập nhật manifest.
- Cuối cùng: re-rank theo rule từ event Kafka.

**Thời gian:** khoảng 2,5–3 ngày làm việc.
- T1–T2: code ~4 giờ, chạy Colab ~2 giờ.
- T3: ~1 giờ.
- T4–T5: ~5 giờ, gồm kiểm tra bằng Chrome.
- T6: ~2 giờ.
- T7: ~5 giờ, cộng 1–2 giờ nếu đánh giá offline.
- T8: ~1,5 giờ.

**Những chỗ tôi muốn đổi so với đề xuất:**
1. Top-K mỗi model một file và catalog có `item_idx`, thay cho một `topk.parquet` cộng `item_mapping`.
2. CB tag và fallback dùng catalog mở rộng 46.418 game và popularity 30 ngày.
3. "Retrain legacy" thực chất chỉ refit Spark ALS; popularity và CB chỉ chấm lại. Ba model này chỉ để so sánh, cold = 0.
4. Event từ web đi topic riêng, re-rank chạy trong backend chứ không trong Spark.
5. Giữ 100k user view full.
6. Phải nới quy tắc "không sửa `src/steam_rec/`" cho phần serving và export.
7. Dùng `overnight.sh` chạy foreground thay cho job tách rời của `/colab-cli`.
