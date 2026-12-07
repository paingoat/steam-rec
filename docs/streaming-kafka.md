# Nhánh streaming (Kafka): bàn giao

> Người làm nhánh `stream/kafka` (và agent của họ) đọc file này trước khi viết code.
> Hạn: **13/12/2026**, mở PR vào `dev`. Đồ án nộp 14/12.

## Mục tiêu

Giả lập hệ thống chạy online: phát lại các review của **giai đoạn test** (01/11–31/12/2022) như thể người chơi
Steam đang viết review theo thời gian thực. Dùng Kafka + Spark Structured Streaming để:

1. **Game đang hot**: game nhận nhiều review tích cực nhất trong cửa sổ thời gian gần đây.
2. **Gợi ý có trúng không**: khi user A review tích cực game B, kiểm tra B có nằm trong top-20 ALS đã tính sẵn cho A.
   Từ đó ra hit-rate theo cửa sổ thời gian.
3. **Tốc độ**: số sự kiện/giây và độ trễ (p50, p95).

Gợi ý **không** được tính lại online. Top-20 đã có sẵn từ batch; streaming chỉ tra cứu và đo đạc.

## Quy tắc bắt buộc

- Code mới đặt trong **`streaming/`** (cùng `infra/stream/` cho docker-compose). Nếu cần hiển thị trên web thì thêm
  endpoint/adapter trong `web/`.
- **Không sửa `src/steam_rec/`** và `configs/`. Chỉ đọc kết quả batch (read-only). Cần API mới thì đề xuất cho chủ dự án.
- Không commit dữ liệu (`data/` đã gitignore) và không commit secret (`.env`, token…).
- Không cần Colab, MinIO hay Spark nặng. Máy 16 GB: chạy Spark `local[2]` hoặc `local[4]`.

## Dữ liệu (không cần token)

```bash
uv sync
# 1) Kết quả mô hình: top-20 cho mỗi user + danh sách game  ->  data/lake/artifacts/<run_id>/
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
- Chỉ **221.467 dòng (123.208 user)** thuộc user có top-20 sẵn. Hit-rate chỉ tính trên phần này; các dòng còn lại vẫn dùng
  cho "game đang hot" và đo tốc độ.
- `date` chỉ có ngày nên producer tự rải đều các review trong một ngày, hoặc phát theo tốc độ cố định (`--rate`).

**Kết quả batch** (run `20261125T045027Z-dbf308a-v2full`, trong `data/lake/artifacts/<run_id>/`):

- `topk/*.parquet`: `user_id, app_id, rank (1–20), score, model ('als' | 'cb' | 'popularity'), run_id`. Dùng `model = 'als'`.
- `catalog/*.parquet`: `item_idx, app_id, title, rating, positive_ratio, price_final, tags` (để hiện tên game).

## Việc cần làm

| # | Việc | Xong khi |
|---|---|---|
| 1 | `infra/stream/docker-compose.yml`: Kafka 1 node (image `apache/kafka`, chế độ KRaft) + Kafka UI | Mở được Kafka UI |
| 2 | `streaming/producer.py`: đọc file replay, gửi từng dòng (JSON) vào topic `steam.reviews` (3 partition, key = `user_id`), có tham số `--rate` (sự kiện/giây) | Thấy message trên Kafka UI |
| 3 | `streaming/stream_job.py`: Spark Structured Streaming đọc topic → tính (1) game hot theo cửa sổ thời gian, (2) hit-rate top-20 ALS, (3) tốc độ/độ trễ → ghi kết quả (Parquet trong `data/stream/` hoặc Postgres). Mỗi query có `checkpointLocation` | Tắt job, bật lại không mất và không trùng dữ liệu |
| 4 | Hiển thị: mục "Đang hot" trên web (endpoint trong `web/backend`) **hoặc** dashboard đơn giản (Streamlit) | Demo được trực tiếp |
| 5 | Benchmark `--rate` 100 / 1.000 / 5.000; viết phần báo cáo + 3–4 slide (kiến trúc, schema, số đo) | Có bảng số liệu + ảnh |

Message gửi vào Kafka (JSON):

```json
{"user_id": 1304, "app_id": 331470, "is_recommended": true, "hours": 175.1,
 "date": "2022-11-01", "sent_at": "2026-12-10T09:00:00.123Z"}
```

`sent_at` là lúc producer gửi, dùng để đo độ trễ.

## Ghi chú kỹ thuật

- PySpark của dự án là **4.0.5** (Scala 2.13), nên connector Kafka là
  `org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5` (`--packages` hoặc `spark.jars.packages`).
- Hit-rate: nạp top-20 ALS thành bảng tĩnh, rồi join stream (review tích cực) với bảng tĩnh theo `(user_id, app_id)`.
- Hit-rate trên luồng replay sẽ xấp xỉ Recall offline, vì cùng dữ liệu test. Điều cần chứng minh là hệ thống
  **giám sát chất lượng online được**, không phải tìm ra con số mới.
- Tham khảo cách nhóm trước làm: Nhóm 10 IE212 (topic `lca-stream`, replay tập test qua Spark Streaming, đo MAE online
  và p95), và repo `lamnguyentuan/IE212-BigData` (`producer_simulator.py`, `main_stream.py`). Repo đó thiếu checkpoint,
  mình không lặp lại lỗi này.
