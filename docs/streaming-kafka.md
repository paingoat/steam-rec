# Nhánh streaming (Kafka): bàn giao

> Người làm nhánh `stream/kafka` (và agent của họ) đọc file này trước khi viết code.
> Hạn: **13/12/2026**, mở PR vào **`main`**. Đồ án nộp 14/12.
> Cập nhật 08/12/2026 theo benchmark v3 (`reports/benchmark_v3.md`): mô hình chính là **SASRec**, ALS là baseline.

## Mục tiêu

Giả lập hệ thống chạy online: phát lại các review của **giai đoạn test** (01/11–31/12/2022) như thể người chơi
Steam đang viết review theo thời gian thực. Dùng Kafka + Spark Structured Streaming để:

1. **Game đang hot**: game nhận nhiều review tích cực nhất trong cửa sổ thời gian gần đây.
2. **Gợi ý có trúng không**: khi user A review tích cực game B, kiểm tra B có nằm trong top-20 đã tính sẵn cho A,
   **tách theo từng mô hình** (SASRec, ALS…). Từ đó ra hit-rate theo cửa sổ thời gian.
3. **Tốc độ**: số sự kiện/giây và độ trễ (p50, p95).

Gợi ý **không** được tính lại online. Top-20 là ảnh chụp tại ngày 01/11/2022, tính sẵn từ batch; streaming chỉ tra cứu
và đo đạc.

## Kết quả v3 liên quan đến streaming

Benchmark v3 (run `20261207T160150Z-1aed5df-v3full`, test chấm một lần, protocol B = refit trên train+val):

| Mô hình | test R@20 | test NDCG@20 | Vai trò trong streaming |
|---|---|---|---|
| **SASRec d128** | **0.2187** | **0.0980** | mô hình chính |
| EASE λ300 | 0.1579 | 0.0703 | tuỳ chọn |
| pop_recent 30 ngày | 0.1456 | 0.0753 | baseline không cá nhân hoá |
| Spark ALS r32 (v2) | 0.1303 | 0.0581 | baseline (mô hình cũ của v2) |

Điều cần chứng minh trên luồng: **thứ tự các mô hình giữ nguyên khi chạy online** (SASRec > ALS), và hệ thống
**giám sát được chất lượng theo thời gian** (top-20 là ảnh chụp tĩnh nên hit-rate có thể giảm dần qua các tuần).

## Quy tắc bắt buộc

- Code mới đặt trong **`streaming/`** (cùng `infra/stream/` cho docker-compose). Nếu cần hiển thị trên web thì thêm
  endpoint/adapter trong `web/`.
- **Không sửa `src/steam_rec/`** và `configs/`. Chỉ đọc kết quả batch (read-only). Cần API mới thì đề xuất cho chủ dự án.
- Không commit dữ liệu (`data/` đã gitignore) và không commit secret (`.env`, token…).
- Không cần Colab, MinIO hay Spark nặng. Máy 16 GB: chạy Spark `local[2]` hoặc `local[4]`.
- Lệnh nặng ở local (Spark, docker) chạy qua `scripts/local/guard.sh <test|docker|light> -- <lệnh>`; không chạy hai
  tiến trình nặng cùng lúc.

## Dữ liệu (không cần token)

```bash
uv sync
# 1) Danh sách game (catalog, để hiện tên game)  ->  data/lake/artifacts/<run_id>/catalog/
uv run --with huggingface_hub python scripts/demo/fetch_bundle.py
# 2) File replay (13 MB)  ->  data/replay/
uv run --with huggingface_hub python -c "from huggingface_hub import hf_hub_download as d; [d('paingoat/steam-rec-demo', f'replay/{f}', repo_type='dataset', local_dir='data') for f in ('replay_test.parquet', 'replay_manifest.json')]"
sha256sum data/replay/replay_test.parquet   # phải bằng sha256 trong replay_manifest.json
```

**`data/replay/replay_test.parquet`**: review gốc của Kaggle v28 có `date >= 2022-11-01`, đã sắp theo `date`.

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `user_id` | int64 | người review (cùng id với top-K) |
| `app_id` | int32 | game |
| `is_recommended` | bool | true = Recommend (tích cực) |
| `hours` | float32 | số giờ đã chơi |
| `date` | date | ngày review (chỉ có ngày, không có giờ) |

- Có 2.284.830 dòng, 1,75 triệu user, 21.976 game, 86% là tích cực.
- `date` chỉ có ngày nên producer tự rải đều các review trong một ngày, hoặc phát theo tốc độ cố định (`--rate`).
- Mọi dòng đều dùng cho "game đang hot" và đo tốc độ; hit-rate chỉ tính trên dòng của user có top-20.

### Top-20 cho streaming: `data/replay/topk_stream.parquet` (đang chờ chủ dự án xuất)

> **Không dùng `topk/` trong bundle demo (run v2) để tính hit-rate.** Bundle đó che *toàn bộ* game user đã review,
> kể cả review trong giai đoạn test, nên game user review trên luồng không bao giờ nằm trong top-20 của họ.
> Đã kiểm tra: 0 hit trên 199.229 review tích cực, cho cả `als`, `cb`, `popularity`. Bundle demo chỉ dùng cho catalog.

File mới (chủ dự án xuất từ run v3 trên Colab, đưa lên HF `paingoat/steam-rec-demo` cạnh file replay):

```bash
uv run --with huggingface_hub python -c "from huggingface_hub import hf_hub_download as d; [d('paingoat/steam-rec-demo', f'replay/{f}', repo_type='dataset', local_dir='data') for f in ('topk_stream.parquet', 'topk_stream_manifest.json')]"
```

| Cột | Kiểu | Ý nghĩa |
|---|---|---|
| `user_id` | int64 | cùng id với replay |
| `app_id` | int32 | game được gợi ý |
| `rank` | int16 | 1–20 |
| `score` | float32 | điểm của mô hình (chỉ so sánh trong cùng mô hình) |
| `model` | string | `sasrec`, `als`; có thể thêm `ease`, `pop_recent` |
| `run_id` | string | run v3 |

Cách tính (đúng như protocol B của benchmark): mô hình refit trên dữ liệu trước 01/11/2022, chỉ che game user đã
review **trước** 01/11/2022. User là 100k user đánh giá test của benchmark. Số user, số dòng và SHA-256 ghi trong
`topk_stream_manifest.json`.

**Trong lúc chờ file**: làm trước việc 1–3 phần "game hot" và "tốc độ" (không cần top-K). Code hit-rate viết theo
schema ở trên, đọc `model` từ dữ liệu (không viết cứng `'als'`), thử bằng một file top-K giả nhỏ tự tạo.

## Việc cần làm

| # | Việc | Xong khi |
|---|---|---|
| 1 | `infra/stream/docker-compose.yml`: Kafka 1 node (image `apache/kafka`, chế độ KRaft) + Kafka UI | Mở được Kafka UI |
| 2 | `streaming/producer.py`: đọc file replay, gửi từng dòng (JSON) vào topic `steam.reviews` (3 partition, key = `user_id`), có tham số `--rate` (sự kiện/giây) | Thấy message trên Kafka UI |
| 3 | `streaming/stream_job.py`: Spark Structured Streaming đọc topic → tính (1) game hot theo cửa sổ thời gian, (2) hit-rate top-20 **theo từng mô hình**, (3) tốc độ/độ trễ → ghi kết quả (Parquet trong `data/stream/` hoặc Postgres). Mỗi query có `checkpointLocation` | Tắt job, bật lại không mất và không trùng dữ liệu |
| 4 | Hiển thị: mục "Đang hot" + hit-rate SASRec vs ALS theo thời gian trên web (endpoint trong `web/backend`) **hoặc** dashboard đơn giản (Streamlit) | Demo được trực tiếp |
| 5 | Benchmark `--rate` 100 / 1.000 / 5.000; viết phần báo cáo + 3–4 slide (kiến trúc, schema, số đo, so sánh hit-rate online với R@20 offline) | Có bảng số liệu + ảnh |

Message gửi vào Kafka (JSON):

```json
{"user_id": 1304, "app_id": 331470, "is_recommended": true, "hours": 175.1,
 "date": "2022-11-01", "sent_at": "2026-12-10T09:00:00.123Z"}
```

`sent_at` là lúc producer gửi, dùng để đo độ trễ.

## Ghi chú kỹ thuật

- PySpark của dự án là **4.0.5** (Scala 2.13), nên connector Kafka là
  `org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5` (`--packages` hoặc `spark.jars.packages`).
- Hit-rate: nạp `topk_stream.parquet` thành bảng tĩnh, join stream (review tích cực) với bảng tĩnh theo
  `(user_id, app_id)`, rồi nhóm theo `model` và cửa sổ thời gian. Mẫu số của mỗi mô hình là số review tích cực của
  user có top-20 của mô hình đó.
- Hit-rate online sẽ **thấp hơn** R@20 offline: offline chỉ chấm game/user "warm" và tính trung bình theo user, còn
  luồng có cả game mới ra trong tháng 11–12 và tính theo từng review. Cần so **thứ tự** giữa các mô hình, không so
  con số tuyệt đối.
- SASRec là mô hình chuỗi: về nguyên tắc có thể cập nhật gợi ý sau mỗi review mới, nhưng việc đó nằm ngoài phạm vi
  nhánh này (cần chạy mô hình online, trái quy tắc "không tính lại"). Có thể nêu như hướng phát triển trong báo cáo.
- Tham khảo cách nhóm trước làm: Nhóm 10 IE212 (topic `lca-stream`, replay tập test qua Spark Streaming, đo MAE online
  và p95), và repo `lamnguyentuan/IE212-BigData` (`producer_simulator.py`, `main_stream.py`). Repo đó thiếu checkpoint,
  mình không lặp lại lỗi này.
