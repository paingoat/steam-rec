# Streaming (Kafka): đặc tả, dữ liệu và đáp án

> **Trạng thái (14/12/2026):** đã merge vào `main` (PR #8 Kafka + Spark Structured Streaming, PR #9 dữ liệu v4.1,
> PR #10 chạy end-to-end, PR #12 serving bundle). Dữ liệu là **serving bundle v4.1** dùng chung với web và CLI:
> top-20 của **15 hệ** trên 100k user, có cả game lạnh (HF `serving/v4.1/`). Chạy toàn bộ stack (producer →
> `stream_job --once` → `check_reference.py`) ngày 14/12 khớp tuyệt đối đáp án ở mục 4 cho cả 15 hệ và mọi tuần;
> 5 hệ của bản 11/12 giữ đúng từng hit.
> Cách chạy: [`streaming/README.md`](../streaming/README.md). Kiến trúc và benchmark:
> [`streaming-report.md`](streaming-report.md). Sửa code streaming thì đọc hết file này trước.

## 0. Tóm tắt

| Mục | Giá trị |
|---|---|
| Thành phần | Kafka (KRaft) + producer phát lại review + Spark Structured Streaming tính game hot, hit-rate theo hệ, throughput/latency + dashboard Streamlit + benchmark |
| Thư mục | `streaming/`, `infra/stream/`, `tests/stream/`; dependency group `stream` trong `pyproject.toml` |
| **Hạ tầng Docker** | Theo **[`docs/infra-contract.md`](infra-contract.md)**: network ngoài `steam-rec-net`, project `steam-rec-stream`, service `kafka` (`kafka:9092` trong network, `127.0.0.1:9094` từ host) và `kafka-ui` (host 8090). Chạy `scripts/infra/net.sh` trước `docker compose up` |
| **Không sửa từ code streaming** | `src/steam_rec/`, `configs/`, `scripts/colab/`, `scripts/demo/` (thiếu API thì đề xuất cho chủ dự án) |
| Lấy dữ liệu | `uv run --with huggingface_hub python scripts/demo/fetch_serving.py` → `data/serving/v4.1/` + `data/replay/` (~60 MB, kiểm tra SHA-256) |
| Tiêu chí đúng | Phát lại **toàn bộ** replay thì hit-rate mỗi hệ phải **bằng đúng** số trong mục 4 (`streaming.check_reference`) |
| Không dùng | `topk/` trong bundle demo v2 (`fetch_bundle.py`, deprecated): hit-rate luôn bằng 0, xem mục 6 |
| CI | `uv run ruff check` và `uv run pytest -q` |

## 1. Mục tiêu

Giả lập hệ thống chạy online: phát lại các review của **giai đoạn test** (01/11–31/12/2022) như thể người chơi Steam
đang viết review theo thời gian thực, rồi dùng Kafka + Spark Structured Streaming để:

1. **Game đang hot**: game nhận nhiều review tích cực nhất trong cửa sổ thời gian gần đây.
2. **Gợi ý có trúng không**: khi user A review tích cực game B, kiểm tra B có nằm trong top-20 đã tính sẵn cho A,
   **tách theo từng mô hình**. Từ đó ra hit-rate theo cửa sổ thời gian.
3. **Tốc độ**: số sự kiện/giây và độ trễ (p50, p95).

Gợi ý **không** được tính lại online. Top-20 là ảnh chụp tại ngày 01/11/2022 (như một hệ thống vừa deploy hôm đó),
streaming chỉ tra cứu và đo đạc. Điều cần chứng minh:

- Thứ tự các mô hình **giữ nguyên khi chạy online** (H1 > SASRec > EASE).
- Slot "game mới đang hot" (`h1_new_hot`) có lợi khi index CF đóng băng, và lợi ích đó giảm dần theo thời gian.
- Hệ thống **giám sát được chất lượng theo thời gian**: hit-rate theo tuần, và phản ứng với sự kiện (mục 4: tuần sale
  21/11).

## 2. Quy tắc bắt buộc

- Code mới đặt trong **`streaming/`**, docker-compose trong **`infra/stream/`**. Hiển thị trên web thì thêm
  endpoint/adapter trong `web/` (đọc `docs/web-demo.md` trước).
- **Không sửa `src/steam_rec/`, `configs/`, `scripts/colab/`, `scripts/demo/`.** Chỉ đọc dữ liệu trong `data/replay/`.
- Thư viện mới (client Kafka, Streamlit…) thêm vào **dependency group riêng** trong `pyproject.toml`, ví dụ
  `[dependency-groups] stream = ["confluent-kafka>=2.6", "streamlit>=1.40"]`, rồi chạy `uv sync --group stream`.
  Không thêm vào `dependencies` chính.
- Không commit dữ liệu (`data/` đã gitignore) và không commit secret (`.env`, token…).
- Không cần Colab, MinIO, Drive hay token HF.
- Máy local yếu (16 GB RAM): Spark chạy `local[2]` hoặc `local[4]`, `spark.driver.memory` không quá 4g, không chạy hai
  tiến trình nặng cùng lúc. Lệnh nặng có thể chạy qua `scripts/local/guard.sh <test|docker|light> -- <lệnh>`
  (giới hạn RAM/CPU). **Không** chạy `steam-rec run` (pipeline batch) trên máy local.
- Code mới phải qua `ruff` (line-length 110). Test không được cần Kafka thật (đánh dấu `@pytest.mark.integration`
  nếu cần, vì CI bỏ qua marker này).

## 3. Dữ liệu

```bash
uv sync --group dev                                                    # Python 3.13 qua uv, Java 17 cho Spark
uv run --with huggingface_hub python scripts/demo/fetch_serving.py     # -> data/serving/v4.1/ + data/replay/, in "ok" cho từng file
```

Nguồn: HF dataset public `paingoat/steam-rec-demo`, thư mục `serving/v4.1/` (top-K, catalog, manifest) và `replay/`
(file replay). Bản cũ `fetch_stream.py` (`replay/topk_stream.parquet`, 5 hệ) đã deprecated; định dạng của nó được
giữ mô tả bên dưới để đối chiếu. Chạy lại là an toàn: script kiểm tra SHA-256
theo manifest và báo lỗi nếu file hỏng.

### `data/replay/replay_test.parquet`: luồng sự kiện để phát lại

Review gốc Kaggle v28 có `date >= 2022-11-01`, đã sắp theo `date`. 2.284.830 dòng, 1,75 triệu user, 21.976 game,
86% tích cực. Không có cặp `(user_id, app_id)` tích cực nào bị trùng.

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `user_id` | int64 | người review |
| `app_id` | int32 | game |
| `is_recommended` | bool | true = Recommend (tích cực) |
| `hours` | float32 | số giờ đã chơi |
| `date` | date | ngày review, chỉ có ngày, không có giờ (01/11–31/12/2022) |

### `data/serving/v4.1/topk/<model>.parquet`: top-20 tính sẵn (bảng tĩnh)

Mỗi hệ một file, cùng cột như dưới (trừ `run_id`, nằm trong `manifest.json`); `stream_job` đọc cả thư mục `topk/`.
15 hệ × 100k user × 20 = 30.000.000 dòng (khoảng 45 MB). Danh sách hệ, nhãn, nhóm và số liệu offline ở
`manifest.json["models"]`; định dạng đầy đủ ở `docs/data-contracts.md` (mục serving bundle). Bản cũ
`data/replay/topk_stream.parquet` (5 hệ, một file):

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `user_id` | int64 | cùng id với replay |
| `app_id` | int32 | game được gợi ý |
| `rank` | int16 | 1–20, mỗi `(model, user_id)` không trùng rank và không trùng game |
| `model` | string | `sasrec`, `ease`, `pop_recent_ext`, `h1`, `h1_new_hot` |
| `run_id` | string | `20261207T160150Z-1aed5df-v3full` |

- 100.000 user × 20 × 5 hệ = 10.000.000 dòng (13 MB). Cả 5 hệ dùng **cùng** 100k user: view `full` của benchmark v4
  (mẫu theo hash trong các user có review tích cực ở giai đoạn test). Không có cột `score`: chỉ dùng `rank`.
- Cách tính (protocol B của benchmark): mô hình học trên dữ liệu trước 01/11/2022, chỉ che game user đã review
  **trước** 01/11/2022. Vì vậy game user review trong luồng có thể nằm trong top-20 của họ.
- Gợi ý chọn trong **không gian item mở rộng** (46.418 game): ngoài 30.715 game trong index CF còn có game lạnh (ra mắt
  trước 01/11/2022 nhưng chưa có trong index). Chỉ `pop_recent_ext` và slot cuối của `h1_new_hot` gợi ý được game lạnh.
- ndcg@20 offline của chính các file này khớp **tuyệt đối** `reports/benchmark_v4.md` (test B), stage kiểm tra trước
  khi ghi:

| `model` | Hệ | ndcg@20 warm | ndcg@20 full | Vai trò |
|---|---|---|---|---|
| `sasrec` | SASRec d128 (v3) | 0.0978 | 0.0833 | mô hình đơn tốt nhất |
| `ease` | EASE λ300 (v3) | 0.0703 | 0.0601 | mô hình phụ |
| `pop_recent_ext` | phổ biến 30 ngày, cả game lạnh | 0.0331 | 0.0842 | baseline không cá nhân hoá |
| `h1` | H1 = RRF của SASRec (1,0) + EASE (0,25) | **0.1004** | 0.0855 | **mặc định production của v4.1** |
| `h1_new_hot` | H1, slot 20 thay bằng game mới đang hot (ra mắt ≤ 30 ngày trước 01/11, xếp theo review tích cực 30 ngày, bỏ game đã chơi và đã có trong H1) | 0.0986 | **0.0943** | phương án C (sau cờ / A/B test) |

### `data/replay/catalog.parquet`: tên game

`app_id int32, title string, rating string, positive_ratio int32, price_final double, tags list<string>,
indexed bool`. Gồm 46.418 game của không gian mở rộng; `indexed = false` là game lạnh (ngoài index CF). Game ra mắt
từ 01/11 trở đi **không có** trong catalog: khi đó hiển thị `app_id`, không được bỏ sự kiện.

### Manifest

- `replay_manifest.json`: số dòng, SHA-256 của file replay.
- `stream_manifest.json`: run_id, protocol, metrics từng mô hình, SHA-256, và **`reference_hit_rate`** (đáp án ở
  mục 4, dạng JSON, đọc bằng code để so sánh tự động).

## 4. Đáp án: hit-rate tham chiếu (tiêu chí "đúng")

**Định nghĩa** (stream job phải tính đúng như vậy):

- Sự kiện được tính = review **tích cực** (`is_recommended = true`) của user **có** top-20 của mô hình đó.
- Trúng (hit) = `(user_id, app_id)` của review nằm trong top-20 của mô hình đó (bất kể rank).
- Hit-rate = số hit / số sự kiện được tính. Tính riêng cho từng `model`.
- Theo tuần: nhóm theo **`date` của review** (event time, tuần bắt đầu thứ Hai), không theo thời điểm xử lý.

Phát lại toàn bộ replay (1.969.179 review tích cực, trong đó 153.695 thuộc 100k user có top-20) phải ra:

| Hệ | Hit | trong đó game lạnh | Sự kiện được tính | **Hit-rate** |
|---|---|---|---|---|
| `sasrec` | 25.182 | 0 | 153.695 | **0.1638** |
| `ease` | 19.507 | 0 | 153.695 | **0.1269** |
| `h1` | 26.001 | 0 | 153.695 | **0.1692** |
| `pop_recent_ext` | 17.903 | 8.253 | 153.695 | **0.1165** |
| `h1_new_hot` | 30.337 | 5.154 | 153.695 | **0.1974** |

Từ serving bundle v4.1 (14/12, `data/serving/v4.1/manifest.json["reference_hit_rate"]`, 15 hệ), 5 hệ trên giữ
**đúng từng hit**; 10 hệ thêm vào (cùng 100k user, cùng 153.695 sự kiện), xếp theo hit-rate:

| Hệ | Nhóm | Hit | trong đó game lạnh | Sự kiện được tính | **Hit-rate** | ndcg@20 full offline |
|---|---|---|---|---|---|---|
| `two_tower_cold_fx` | content | 18.544 | 200 | 153.695 | **0.1207** | 0.0574 |
| `two_tower` | collaborative | 18.077 | 379 | 153.695 | **0.1176** | 0.0574 |
| `two_tower_cold` | content | 17.358 | 69 | 153.695 | **0.1129** | 0.0536 |
| `ials` | collaborative | 16.215 | 0 | 153.695 | **0.1055** | 0.0508 |
| `als_spark` | legacy | 15.988 | 0 | 153.695 | **0.1040** | 0.0498 |
| `pop_recent` | popularity | 15.778 | 0 | 153.695 | **0.1027** | 0.0646 |
| `popularity_all` | legacy | 6.914 | 0 | 153.695 | **0.0450** | 0.0202 |
| `cb_tfidf` | legacy | 5.616 | 0 | 153.695 | **0.0365** | 0.0174 |
| `cb_ext` | content | 4.492 | 601 | 153.695 | **0.0292** | 0.0141 |
| `cb_emb_ext` | content | 4.022 | 516 | 153.695 | **0.0262** | 0.0123 |

Nhận xét: thứ tự online gần như theo offline (ndcg full); ngoại lệ là `pop_recent` (offline 0.0646, trên iALS và ALS)
xuống dưới iALS/ALS khi phát lại (giả thuyết: list phổ biến đóng băng ngày 01/11 cũ dần qua 2 tháng; chưa kiểm chứng). Spark ALS (0.1040) ngang
iALS (0.1055); ba baseline legacy chỉ chấm game trong index nên không có hit game lạnh. Các model content gợi ý được game mới nhưng hit-rate thấp (0.026–0.029),
đúng như benchmark v4 (content yếu với game lạnh).

Theo tuần (hit-rate):

| Tuần (thứ Hai) | Sự kiện được tính | sasrec | ease | h1 | pop_recent_ext | h1_new_hot |
|---|---|---|---|---|---|---|
| 2022-10-31 | 10.342 | 0.148 | 0.134 | 0.160 | 0.156 | 0.220 |
| 2022-11-07 | 11.567 | 0.145 | 0.140 | 0.157 | 0.112 | 0.193 |
| 2022-11-14 | 11.118 | 0.133 | 0.123 | 0.144 | 0.141 | 0.221 |
| 2022-11-21 | 51.049 | 0.184 | 0.108 | 0.180 | 0.144 | 0.213 |
| 2022-11-28 | 16.346 | 0.162 | 0.135 | 0.172 | 0.104 | 0.192 |
| 2022-12-05 | 12.532 | 0.146 | 0.131 | 0.155 | 0.076 | 0.167 |
| 2022-12-12 | 11.586 | 0.160 | 0.141 | 0.171 | 0.090 | 0.184 |
| 2022-12-19 | 13.809 | 0.162 | 0.143 | 0.167 | 0.084 | 0.176 |
| 2022-12-26 | 15.346 | 0.165 | 0.140 | 0.174 | 0.080 | 0.177 |

Nhận xét để đưa vào báo cáo:

- **H1 hơn SASRec ở 8/9 tuần** (tổng 0.1692 so với 0.1638), khớp kết quả offline. Thứ tự H1 > SASRec > EASE giữ nguyên.
- **`h1_new_hot` cao nhất: 0.1974, hơn H1 17%**. 5.154 hit đến từ game lạnh, là loại game mà CF không gợi ý được.
- **Lợi thế của slot `new_hot` giảm dần:** hơn H1 +0.060 ở tuần đầu, chỉ còn +0.003 ở tuần cuối. Danh sách "game mới
  đang hot" đóng băng tại 01/11 nên cũ dần. Đây là bằng chứng online cho quyết định chu kỳ cập nhật (xem
  `reports/v4-tom-tat.md`): nếu dùng slot này thì danh sách cần làm mới thường xuyên, ví dụ hằng ngày từ chính luồng
  review.
- Tuần 21/11 (Steam Autumn Sale): lượng review gấp khoảng 4 lần. SASRec tăng (0.184), EASE giảm (0.108).

Tự kiểm tra: `streaming/check_reference.py` đọc kết quả của stream job, so với
`manifest.json["reference_hit_rate"]["models"][m]["hits"]` của bundle (hoặc `stream_manifest.json` cũ) và `["covered_positive_rows"]`. Kết quả phải khớp
**tuyệt đối** khi phát lại hết replay một lần. Nếu lệch: đã đếm trùng (checkpoint sai) hoặc mất sự kiện.

## 5. Thành phần đã có

| Thành phần | File | Ghi chú |
|---|---|---|
| Kafka KRaft + Kafka UI | `infra/stream/docker-compose.yml` | theo `docs/infra-contract.md`; topic `steam.reviews` 3 partition và `steam.web.events` (re-rank của web) do `kafka-init` tạo; Kafka UI ở `127.0.0.1:8090` |
| Producer | `streaming/producer.py` | đọc `replay_test.parquet` theo `date`, message JSON (mục 7), key `user_id`; `--rate`, `--limit`, `--start-date` |
| Stream job | `streaming/stream_job.py` | Spark Structured Streaming, `foreachBatch`, checkpoint riêng; ghi `data/stream/{hot,hitrate,metrics}/` |
| Kiểm tra đáp án | `streaming/check_reference.py` | so với `data/serving/v4.1/manifest.json["reference_hit_rate"]` (cũ: `stream_manifest.json`), exit 1 nếu lệch |
| Đánh giá re-rank | `streaming/rerank_eval.py` | hit@10 list đóng băng so với list re-rank theo rule của web, trên replay (không cần Kafka) |
| Dashboard | `streaming/dashboard.py` | Streamlit: game hot, hit-rate theo tuần của từng hệ, throughput/latency |
| Benchmark | `streaming/benchmark.py` | topic riêng `steam.bench`; kết quả ở `docs/streaming-report.md` mục 3 |
| Hướng dẫn chạy | `streaming/README.md` | chạy từ đầu, demo live, benchmark, dọn checkpoint |

## 6. Vì sao không dùng `topk/` của bundle demo

`scripts/demo/fetch_bundle.py` tải bundle v2 (`data/lake/`). `topk/` trong đó được tính bằng cách che **mọi** game
user đã review, **kể cả** review trong giai đoạn test. Vì vậy game user review trên luồng không bao giờ có trong
top-20 của họ. Đã kiểm tra: 0 hit trên 199.229 review tích cực, cho mọi mô hình. Streaming **chỉ** dùng serving
bundle v4.1 (`data/serving/v4.1/`, chỉ che lịch sử trước 01/11/2022).

Từ PR #12, web, `steam-rec demo` và streaming cùng đọc serving bundle v4.1. Bundle v2 không còn được dùng; 3 model
của nó (ALS, CB TF-IDF, popularity) đã chạy lại theo protocol B và nằm trong bundle (`als_spark`, `cb_tfidf`,
`popularity_all`).

## 7. Message Kafka

Topic `steam.reviews`, 3 partition, key = `user_id` (dạng chuỗi), value JSON:

```json
{"user_id": 1304, "app_id": 331470, "is_recommended": true, "hours": 175.1,
 "date": "2022-11-01", "sent_at": "2026-12-10T09:00:00.123Z"}
```

`sent_at` là lúc producer gửi (UTC, ISO-8601, có mili giây), dùng để đo độ trễ. Schema khi đọc ở Spark:
`user_id long, app_id int, is_recommended boolean, hours float, date date, sent_at timestamp`.

## 8. Ghi chú kỹ thuật

- PySpark của dự án là **4.0.5** (Scala 2.13), nên connector Kafka là
  `org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5` (`spark.jars.packages`). Cần Java 17.
- Hit-rate: nạp thư mục `topk/` thành DataFrame tĩnh (30M dòng, gom thành 1,5M mảng `(user_id, model)`), lọc
  stream lấy review tích cực, rồi:
  - **Mẫu số**: join stream với danh sách `(user_id, model)` có top-K. Cả 15 hệ cùng 100k user, nên mỗi review
    tích cực của 100k user này được tính một lần cho mỗi hệ.
  - **Tử số**: left join theo `(user_id, app_id)` với top-K, đếm số dòng khớp theo `model`.
  - Nhóm theo `model` + `window(date, "7 days", startTime="4 days")`. Lưu ý: epoch 1970-01-01 là thứ Năm, nên cần
    `startTime="4 days"` để cửa sổ bắt đầu từ thứ Hai. Hoặc tự tính cột tuần bằng `date_trunc("week", date)`.
- Đặt `spark.sql.session.timeZone=UTC` để cửa sổ theo ngày/tuần không bị lệch múi giờ.
- Watermark trên `date` (ví dụ 1 ngày) để aggregate theo cửa sổ dùng được output mode `append`.
- Phát lại nhanh thì 2 tháng dữ liệu đi qua trong vài phút. Cửa sổ "game hot" nên tính theo event time `date`
  (ví dụ cửa sổ 1 ngày, trượt 1 ngày), không theo giờ máy.
- Tham khảo: Nhóm 10 IE212 (topic `lca-stream`, replay tập test qua Spark Streaming, đo MAE online và p95), repo
  `lamnguyentuan/IE212-BigData` (`producer_simulator.py`, `main_stream.py`). Repo đó thiếu checkpoint, mình không lặp
  lại lỗi này.

## 9. Nguồn gốc dữ liệu (để viết báo cáo)

- Batch pipeline: `src/steam_rec/` (Spark, chạy trên Colab). Benchmark: `reports/benchmark_v4.md`, nhật ký
  `docs/runlog-v4.md` (mục "Xuất top-K v4.1 cho streaming"). Bản v3 cũ: `reports/benchmark_v3.md`, `docs/runlog-v3.md`.
- Top-K do stage `v4-serving` (`run_v4_serving` trong `src/steam_rec/pipelines/serving_v41.py`) dựng lại từ candidate
  protocol B đã lưu, không fit lại; 3 model legacy do `v4-legacy` (`eval_v4_legacy.py`) tạo candidate. Kiểm tra và
  đáp án do `scripts/demo/verify_serving.py` tạo ra (nhật ký: `docs/runlog-v4.md`, mục "Serving bundle v4.1").
- Có vấn đề về dữ liệu thì báo chủ dự án, không tự tạo lại top-K.
