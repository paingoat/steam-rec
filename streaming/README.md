# streaming/

Lớp streaming (Kafka + Spark Structured Streaming) của steam_rec: phát lại review giai đoạn test, tính game hot,
hit-rate top-20 theo hệ gợi ý (v4.1: SASRec, EASE, Fusion, pop_recent_ext và các hệ khác trong bundle), throughput và độ trễ.

**Đặc tả, dữ liệu, đáp án và quy tắc: [`docs/streaming-kafka.md`](../docs/streaming-kafka.md). Đọc trước khi viết code.**

```bash
uv run --with huggingface_hub python scripts/demo/fetch_serving.py  # -> data/serving/v4.1 (top-20 của 14 hệ) + data/replay/
```

Ba quy tắc:

1. Code streaming nằm trong thư mục này (docker-compose để ở `infra/stream/`).
2. Không sửa `src/steam_rec/`, `configs/`, `scripts/colab/`, `scripts/demo/`.
3. Phát lại hết replay thì hit-rate phải khớp `data/serving/v4.1/manifest.json["reference_hit_rate"]` (14 hệ;
   `stream_job --models a,b` để chỉ theo dõi một số hệ). Topic `steam.web.events` dành cho re-rank của web, không
   tính vào hit-rate.

## Chạy từ đầu

```bash
scripts/infra/net.sh                                              # network ngoài steam-rec-net
docker compose -f infra/stream/docker-compose.yml up -d           # kafka + topic steam.reviews, steam.web.events + kafka-ui (:8090)
uv run --group stream python -m streaming.producer --rate 0       # phát hết replay (~25 s, 2.284.830 message)
docker compose -f infra/stream/docker-compose.yml run --rm stream-job --once   # Spark, ~1 phút -> data/stream/
uv run python -m streaming.check_reference                        # phải in "OK: exact match"
```

Bỏ `--once` để job chạy liên tục, rồi phát với `--rate 1000` để đo độ trễ thật. Với `--once` sau khi đã phát
xong, độ trễ trong `metrics` chỉ là thời gian message nằm chờ trong topic.

Demo live (3 terminal):

```bash
docker compose -f infra/stream/docker-compose.yml run --rm stream-job            # job chạy liên tục
uv run --group stream python -m streaming.producer --rate 5000                   # ~8 phút cho cả replay
uv run --group stream streamlit run streaming/dashboard.py                       # http://localhost:8501
```

Đánh giá offline rule re-rank của web (hit@10 list đóng băng so với list re-rank, không cần Kafka):

```bash
uv run python -m streaming.rerank_eval --model h1 --lam 0.01     # kết quả 14/12: reports/v4/rerank_eval_h1.json
uv run python -m streaming.because_eval                           # hàng "Because You Played X": reports/v4/because_eval.json
```

Benchmark (topic riêng `steam.bench`, không đụng `data/stream/`), kết quả và báo cáo trong
[`docs/streaming-report.md`](../docs/streaming-report.md):

```bash
uv run --group stream python -m streaming.benchmark --rates 100,1000,5000 --seconds 90   # -> data/bench/results.json
```

Spark chỉ chạy trong container (Windows không có winutils). Test Spark chạy như sau:

```bash
docker run --rm -v "$PWD:/app" --entrypoint sh steam-rec-stream-job:spark-4.0.5 \
  -c "pip install -q pytest pyarrow && python -m pytest tests/stream -q -p no:cacheprovider"
```

## Dọn checkpoint

Checkpoint (`data/stream/_checkpoint/`) ghi lại offset Kafka đã đọc. Muốn chạy lại từ đầu thì xoá **cả**
`data/stream/` và topic, để mỗi review chỉ đi qua đúng một lần:

```bash
rm -rf data/stream
docker exec steam-rec-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --topic steam.reviews
docker compose -f infra/stream/docker-compose.yml up kafka-init   # tạo lại topic trống
```
