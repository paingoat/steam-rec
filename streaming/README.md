# streaming/

Lớp streaming (Kafka + Spark Structured Streaming) của steam_rec.
Đặc tả, dữ liệu và quy tắc: **[`docs/streaming-kafka.md`](../docs/streaming-kafka.md)**. Đọc trước khi viết code.

Hai quy tắc:

1. Code streaming nằm trong thư mục này (docker-compose để ở `infra/stream/`).
2. Không sửa `src/steam_rec/` hay `configs/`.
