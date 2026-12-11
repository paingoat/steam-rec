# Nhánh streaming (Kafka): bàn giao

> **Người làm nhánh `stream/kafka` và agent của họ: đọc hết file này trước khi viết code.**
> Hạn: **13/12/2026**, mở PR vào **`main`**. Đồ án nộp 14/12.
> Cập nhật 08/12/2026: dữ liệu v3 đã có đủ trên HF, không cần Drive, Colab hay token.

## 0. Tóm tắt cho agent

| Mục | Giá trị |
|---|---|
| Việc phải làm | Kafka (KRaft) + producer phát lại review + Spark Structured Streaming tính game hot, hit-rate theo mô hình, tốc độ/độ trễ + hiển thị + benchmark |
| Thư mục được viết | `streaming/`, `infra/stream/`, `web/` (chỉ thêm adapter/endpoint), `tests/` (test của streaming), `pyproject.toml` (chỉ thêm dependency group `stream`) |
| **Hạ tầng Docker** | Theo **[`docs/infra-contract.md`](infra-contract.md)**: network ngoài `steam-rec-net`, project `steam-rec-stream`, service `kafka` (`kafka:9092` trong network, `127.0.0.1:9094` từ host) và `kafka-ui` (host 8090). Chạy `scripts/infra/net.sh` trước `docker compose up` |
| **Cấm sửa** | `src/steam_rec/`, `configs/`, `scripts/colab/`, `scripts/demo/` (thiếu API thì đề xuất cho chủ dự án) |
| Lấy dữ liệu | `uv run --with huggingface_hub python scripts/demo/fetch_stream.py` → `data/replay/` (23 MB, kiểm tra SHA-256) |
| Tiêu chí đúng | Phát lại **toàn bộ** replay thì hit-rate mỗi mô hình phải **bằng đúng** số trong mục 4 |
| Không dùng | `topk/` trong bundle demo (`fetch_bundle.py`): hit-rate luôn bằng 0, xem mục 6 |
| Kiểm tra trước PR | `uv run ruff check` và `uv run pytest -q` (CI chạy đúng hai lệnh này) |

Trạng thái: **chưa có code streaming nào**. Mọi thứ trong mục 5 đều đang chờ làm.

## 1. Mục tiêu

Giả lập hệ thống chạy online: phát lại các review của **giai đoạn test** (01/11–31/12/2022) như thể người chơi Steam
đang viết review theo thời gian thực, rồi dùng Kafka + Spark Structured Streaming để:

1. **Game đang hot**: game nhận nhiều review tích cực nhất trong cửa sổ thời gian gần đây.
2. **Gợi ý có trúng không**: khi user A review tích cực game B, kiểm tra B có nằm trong top-20 đã tính sẵn cho A,
   **tách theo từng mô hình**. Từ đó ra hit-rate theo cửa sổ thời gian.
3. **Tốc độ**: số sự kiện/giây và độ trễ (p50, p95).

Gợi ý **không** được tính lại online. Top-20 là ảnh chụp tại ngày 01/11/2022 (như một hệ thống vừa deploy hôm đó),
streaming chỉ tra cứu và đo đạc. Điều cần chứng minh:

- Thứ tự các mô hình **giữ nguyên khi chạy online** (SASRec > EASE > ALS).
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
uv run --with huggingface_hub python scripts/demo/fetch_stream.py      # -> data/replay/, in "ok" cho từng file
```

Nguồn: HF dataset public `paingoat/steam-rec-demo`, thư mục `replay/`. Chạy lại là an toàn: script kiểm tra SHA-256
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

### `data/replay/topk_stream.parquet`: top-20 tính sẵn (bảng tĩnh)

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `user_id` | int64 | cùng id với replay |
| `app_id` | int32 | game được gợi ý |
| `rank` | int16 | 1–20, mỗi `(model, user_id)` không trùng rank và không trùng game |
| `model` | string | `sasrec`, `ease`, `pop_recent`, `als` |
| `run_id` | string | `20261207T160150Z-1aed5df-v3full` |

- 100.000 user × 20 × 4 mô hình = 8.000.000 dòng (9,8 MB). Cả 4 mô hình dùng **cùng** 100k user (user đánh giá test
  của benchmark). Không có cột `score`: chỉ dùng `rank`.
- Cách tính (protocol B của benchmark): mô hình học trên dữ liệu trước 01/11/2022, chỉ che game user đã review
  **trước** 01/11/2022. Vì vậy game user review trong luồng có thể nằm trong top-20 của họ.
- Recall@20 offline của chính các file này khớp `reports/benchmark_v3.md` (cột test B):

| `model` | Mô hình | Recall@20 (test B) | Vai trò |
|---|---|---|---|
| `sasrec` | SASRec d128 (v3, tốt nhất) | 0.2187 | mô hình chính |
| `ease` | EASE λ300 (v3) | 0.1579 | mô hình phụ |
| `als` | Spark ALS rank 32 (mô hình của v2) | 0.1303 | baseline cũ |
| `pop_recent` | Phổ biến 30 ngày gần nhất | 0.1456 | baseline không cá nhân hoá |

### `data/replay/catalog.parquet`: tên game

`app_id int32, title string, rating string, positive_ratio int32, price_final double, tags list<string>`. Gồm
30.715 game của tập train. Một số game xuất hiện trên luồng (game mới ra tháng 11–12) **không có** trong catalog:
khi đó hiển thị `app_id`, không được bỏ sự kiện.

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

Phát lại toàn bộ replay (1.969.179 review tích cực, trong đó 160.151 thuộc 100k user có top-20) phải ra:

| Mô hình | Hit | Sự kiện được tính | **Hit-rate** |
|---|---|---|---|
| `sasrec` | 28.991 | 160.151 | **0.1810** |
| `ease` | 22.436 | 160.151 | **0.1401** |
| `als` | 18.271 | 160.151 | **0.1141** |
| `pop_recent` | 18.116 | 160.151 | **0.1131** |

Theo tuần (hit-rate):

| Tuần (thứ Hai) | Sự kiện được tính | sasrec | ease | pop_recent | als |
|---|---|---|---|---|---|
| 2022-10-31 | 10.097 | 0.172 | 0.158 | 0.099 | 0.122 |
| 2022-11-07 | 11.790 | 0.165 | 0.158 | 0.084 | 0.125 |
| 2022-11-14 | 11.202 | 0.152 | 0.139 | 0.075 | 0.111 |
| 2022-11-21 | 51.773 | 0.209 | 0.123 | 0.164 | 0.104 |
| 2022-11-28 | 17.305 | 0.177 | 0.146 | 0.103 | 0.120 |
| 2022-12-05 | 13.485 | 0.157 | 0.141 | 0.076 | 0.110 |
| 2022-12-12 | 12.556 | 0.169 | 0.150 | 0.087 | 0.122 |
| 2022-12-19 | 15.030 | 0.171 | 0.150 | 0.087 | 0.120 |
| 2022-12-26 | 16.913 | 0.172 | 0.146 | 0.093 | 0.119 |

Nhận xét để đưa vào báo cáo:

- Hit-rate online thấp hơn Recall@20 offline. Lý do: offline chỉ chấm game/user "warm" và lấy trung bình theo user,
  còn luồng tính theo từng review và có cả game mới. Thứ tự các mô hình vẫn giữ nguyên.
- Tuần 21/11 (Steam Autumn Sale) có lượng review gấp khoảng 4 lần tuần thường. Hit-rate của `pop_recent` tăng gấp
  đôi (0.164), SASRec cũng tăng (0.209), còn EASE và ALS giảm. Đây là ví dụ cụ thể cho việc giám sát online.
- Top-20 là ảnh chụp tĩnh nhưng hit-rate không giảm rõ trong 2 tháng.

Tự kiểm tra: viết `streaming/check_reference.py` đọc kết quả của stream job, so với
`stream_manifest.json["reference_hit_rate"]["models"][m]["hits"]` và `["covered_positive_rows"]`. Kết quả phải khớp
**tuyệt đối** khi phát lại hết replay một lần. Nếu lệch: đã đếm trùng (checkpoint sai) hoặc mất sự kiện.

## 5. Việc cần làm

| # | Việc | Xong khi |
|---|---|---|
| 1 | `infra/stream/docker-compose.yml` **theo `docs/infra-contract.md`**: `name: steam-rec-stream`, network ngoài `steam-rec-net`, service `kafka` (image `apache/kafka`, KRaft 1 node, không Zookeeper; listener `PLAINTEXT` `kafka:9092` + `EXTERNAL` `127.0.0.1:9094`) + `kafka-ui` (`provectuslabs/kafka-ui` hoặc tương đương, host 8090). `container_name` tiền tố `steam-rec-`. `mem_limit` = `memswap_limit` (Kafka heap ~512 MB trong container ~1g). Env trong `infra/stream/.env` (gitignored) + `.env.example` | `scripts/infra/net.sh && docker compose -f infra/stream/docker-compose.yml up -d` chạy được, mở được Kafka UI ở `127.0.0.1:8090` |
| 2 | `streaming/producer.py`: đọc `replay_test.parquet` theo thứ tự `date`, gửi từng dòng (JSON, mục 7) vào topic `steam.reviews` (3 partition, key = `user_id`). Tham số `--rate` (sự kiện/giây), `--limit`, `--start-date`. `date` chỉ có ngày nên `--rate` quyết định tốc độ phát | Thấy message trên Kafka UI, đúng số lượng |
| 3 | `streaming/stream_job.py`: Spark Structured Streaming đọc topic → (1) game hot theo cửa sổ trượt trên event time `date`, (2) hit-rate theo `model` × tuần (join stream với bảng tĩnh `topk_stream.parquet`), (3) throughput và độ trễ (`processed_at - sent_at`, p50/p95) → ghi Parquet vào `data/stream/<query>/` (hoặc Postgres). **Mỗi query có `checkpointLocation` riêng** | Tắt job giữa chừng rồi bật lại: không mất, không trùng. Phát lại hết replay thì `check_reference.py` khớp mục 4 |
| 4 | Hiển thị: mục "Đang hot" + biểu đồ hit-rate các mô hình theo tuần, trên web (endpoint trong `web/backend`) **hoặc** dashboard Streamlit (`streaming/dashboard.py`). Tên game lấy từ `catalog.parquet` | Demo được trực tiếp khi producer đang chạy |
| 5 | Benchmark `--rate` 100 / 1.000 / 5.000: throughput thực, p50/p95 độ trễ, CPU/RAM. Viết phần báo cáo (`docs/streaming-report.md`) + 3–4 slide (kiến trúc, schema, số đo, bảng hit-rate online so với Recall@20 offline) | Có bảng số liệu + ảnh |
| 6 | `streaming/README.md`: cách chạy từ đầu (compose → producer → job → dashboard), cách dọn checkpoint | Người khác chạy lại được |

Thứ tự gợi ý: 1 → 2 → 3 (làm game hot trước, rồi hit-rate) → `check_reference.py` → 4 → 5 → 6.

## 6. Vì sao không dùng `topk/` của bundle demo

`scripts/demo/fetch_bundle.py` tải bundle của web demo (run v2). `topk/` trong đó được tính bằng cách che **mọi** game
user đã review, **kể cả** review trong giai đoạn test. Vì vậy game user review trên luồng không bao giờ có trong
top-20 của họ. Đã kiểm tra: 0 hit trên 199.229 review tích cực, cho mọi mô hình. Bundle đó chỉ dành cho web demo.
Streaming **chỉ** dùng `data/replay/`.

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
- Hit-rate: nạp `topk_stream.parquet` thành DataFrame tĩnh (8M dòng; lọc chỉ giữ `user_id, app_id, model`), lọc
  stream lấy review tích cực, rồi:
  - **Mẫu số**: join stream với danh sách `(user_id, model)` có top-K. Cả 4 mô hình cùng 100k user, nên mỗi review
    tích cực của 100k user này được tính một lần cho mỗi mô hình.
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

- Batch pipeline: `src/steam_rec/` (Spark, chạy trên Colab). Benchmark: `reports/benchmark_v3.md`, nhật ký
  `docs/runlog-v3.md` (mục "Xuất top-K cho nhánh streaming").
- Top-K streaming được tạo bởi stage `stream-topk` / `stream-als` / `stream-bundle` trong
  `src/steam_rec/pipelines/modeling_v3.py`. Kiểm tra và đáp án do `scripts/demo/verify_stream.py` tạo ra.
- Có vấn đề về dữ liệu thì báo chủ dự án, không tự tạo lại top-K.
