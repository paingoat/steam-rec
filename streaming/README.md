# streaming/

Lớp streaming (Kafka + Spark Structured Streaming) của steam_rec: phát lại review giai đoạn test, tính game hot,
hit-rate top-20 theo mô hình (SASRec, EASE, ALS, pop_recent), throughput và độ trễ.

**Đặc tả, dữ liệu, đáp án và quy tắc: [`docs/streaming-kafka.md`](../docs/streaming-kafka.md). Đọc trước khi viết code.**

```bash
uv run --with huggingface_hub python scripts/demo/fetch_stream.py   # dữ liệu -> data/replay/ (23 MB)
```

Ba quy tắc:

1. Code streaming nằm trong thư mục này (docker-compose để ở `infra/stream/`).
2. Không sửa `src/steam_rec/`, `configs/`, `scripts/colab/`, `scripts/demo/`.
3. Phát lại hết replay thì hit-rate phải khớp `data/replay/stream_manifest.json["reference_hit_rate"]`.

<!-- Khi đã có code: thêm mục "Chạy từ đầu" (compose -> producer -> stream_job -> dashboard) và "Dọn checkpoint". -->
