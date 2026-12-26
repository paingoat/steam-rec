# Báo cáo nhánh streaming (Kafka + Spark Structured Streaming)

Đặc tả và dữ liệu: [`streaming-kafka.md`](streaming-kafka.md). Cách chạy: [`streaming/README.md`](../streaming/README.md).
Dữ liệu hiện hành là serving bundle v4.1: top-20 của 14 hệ (mục 2, chạy lại 14/12 lúc còn 15 hệ; `h1_new_hot` bỏ ngày 24/12). Benchmark (mục 3) và ảnh dashboard đo ngày 10/12/2026 với bộ v3
(4 mô hình) trên laptop Windows 11 (Docker Desktop, 12 luồng, 8 GB RAM cho Docker).

## 1. Kiến trúc

```
data/replay/replay_test.parquet ──► producer.py ──► Kafka topic steam.reviews ──► stream_job.py (Spark 4.0.5) ──► data/stream/
  (2.284.830 review 01/11–31/12/22)  JSON, key=user_id   3 partition, KRaft 1 node    foreachBatch, local[2]        hot / hitrate / metrics
                                     sent_at = giờ gửi                               + top-20 tĩnh (topk_stream)         │
                                                                                     + checkpoint offset Kafka           ▼
                                                                                                         dashboard.py (Streamlit)
```

| Thành phần | File | Ghi chú |
|---|---|---|
| Kafka (KRaft) + Kafka UI | `infra/stream/docker-compose.yml` | 1 broker, heap 512 MB, topic `steam.reviews` 3 partition do `kafka-init` tạo |
| Producer | `streaming/producer.py` | phát theo thứ tự `date`, `--rate` sự kiện/giây, idempotent (`acks=all`) |
| Stream job | `streaming/stream_job.py` | container `stream-job` (profile `job`), Spark `local[2]`, driver 2 GB, micro-batch ≤ 50.000 message |
| Kiểm tra đáp án | `streaming/check_reference.py` | so với `manifest.json["reference_hit_rate"]` của bundle (cũ: `stream_manifest.json`), exit 1 nếu lệch |
| Dashboard | `streaming/dashboard.py` | Streamlit, tự làm mới 5 s, tên game từ `catalog.parquet` |
| Benchmark | `streaming/benchmark.py` | topic riêng `steam.bench`, lấy mẫu `docker stats` |

**Message** (value JSON, key = `user_id`):
`{"user_id": 1304, "app_id": 331470, "is_recommended": true, "hours": 175.1, "date": "2022-11-01", "sent_at": "2026-12-10T09:00:00.123Z"}`

**Mỗi micro-batch** ghi 3 bảng nhỏ vào `data/stream/<bảng>/batch_id=NNNNNN/`:

| Bảng | Cột | Dùng cho |
|---|---|---|
| `hot` | `date, app_id, reviews, positives` | cộng các batch → game hot trong cửa sổ N ngày theo event time |
| `hitrate` | `week, model, events, hits` | cộng các batch → hit-rate theo mô hình × tuần (thứ Hai) |
| `metrics` | `rows, start, end, latency_p50/p95/max_ms, date_min, date_max` | throughput và độ trễ (= lúc batch xong − `sent_at`) |

**Exactly-once:** checkpoint của Spark lưu offset Kafka của từng batch. Batch bị chạy lại sau khi crash sẽ ghi đè đúng
thư mục `batch_id` của nó (mode `overwrite`) thay vì ghi thêm, nên cộng các bảng không bao giờ đếm trùng. Hit-rate
join luồng với bảng tĩnh `(user_id, model) → mảng top-20` (1.400.000 dòng với bundle 14 hệ, 500.000 với 5 hệ v4.1,
400.000 với v3; cache trong RAM)
rồi `array_contains`.

## 2. Đúng: hit-rate khớp đáp án (v4.1)

**Serving bundle v4.1, 15 hệ (14/12/2026)** (Ubuntu 26.04, Docker native, không bật `kafka-ui`): `stream_job` đọc
thư mục `data/serving/v4.1/topk/` (15 file, 1.500.000 dòng `(user, model)`), topic xoá và tạo lại bằng `kafka-init`
(kèm topic mới `steam.web.events`).

| Bước | Kết quả |
|---|---|
| Producer `--rate 0` | 2.284.830 message trong 16,7 s (136.753 msg/s), 0 lỗi |
| `stream_job --once` | 46 micro-batch, khoảng 45 s xử lý (50.000 review/s; trung vị 80.000 review/s mỗi batch), tổng 1 phút 7 s kể cả khởi động Spark |
| `check_reference.py` | **exact match** cho cả 15 hệ và mọi tuần; 5 hệ cũ ra đúng số hit của 11/12 |

Hit-rate của 14 hệ: `docs/streaming-kafka.md` mục 4. Re-ranking theo rule của web (`steam.web.events`) không đi qua
topic này nên không ảnh hưởng hit-rate.

### Chạy live với 14 hệ (25/12/2026)

Laptop Ryzen 7 7735HS, 16 GB RAM, Ubuntu 26.04. Job chạy liên tục trong khi producer phát đều 5.000 review/s cho tới hết replay.

| Chỉ số | Giá trị |
|---|---|
| Review đã xử lý | 2.284.830, trong 748 micro-batch, 458 s |
| End-to-end | 4.991 review/s |
| Thời gian batch trung bình | 0,37 s |
| Độ trễ p50 / p95 (median theo batch) | 0,70 s / 0,96 s |
| p95 cao nhất | 4,7 s, ở các batch đầu khi job mới khởi động |
| `check_reference.py` | **exact match** cho cả 14 hệ, mọi tuần |

![Tiến độ và game đang hot khi đã phát hết replay](img/stream-dashboard-hot.jpg)

![Throughput và độ trễ theo micro-batch](img/stream-dashboard-speed.jpg)

### Lần chạy 11/12/2026 (5 hệ)


Top-20 của 5 hệ v4.1, 100k user (view `full` của benchmark v4), chụp ngày 01/11/2022. Đáp án
(`docs/streaming-kafka.md`, mục 4) do `scripts/demo/verify_stream.py` tính trên file replay.

**Chạy lại toàn bộ stack ngày 11/12/2026** (Ubuntu 26.04, Docker native, không bật `kafka-ui`, driver 1,5 GB vì máy
còn khoảng 5 GB RAM trống):
- producer `--rate 0` phát 2.284.830 review trong 19,8 s (115.671/s, 0 lỗi);
- `stream_job --once` xử lý hết trong 46 batch (khoảng 77.000–87.000 review/s mỗi batch, nhanh hơn Docker Desktop vì
  bind mount native);
- `check_reference.py` in **`OK: exact match with reference_hit_rate (all models, all weeks)`** cho cả 5 hệ.

| Hệ | Sự kiện được tính | Hit | trong đó game lạnh | Hit-rate online | ndcg@20 full offline (test B) |
|---|---|---|---|---|---|
| SASRec | 153.695 | 25.182 | 0 | 0.1638 | 0.0833 |
| EASE | 153.695 | 19.507 | 0 | 0.1269 | 0.0601 |
| **Fusion** (`h1`, SASRec + 0,25·EASE, mặc định) | 153.695 | 26.001 | 0 | **0.1692** | 0.0855 |
| pop_recent_ext | 153.695 | 17.903 | 8.253 | 0.1165 | 0.0842 |

- **Thứ tự offline giữ nguyên khi chạy online:** Fusion > SASRec > EASE, và Fusion hơn SASRec ở 8/9 tuần.
- **Tuần 21/11 (Steam Autumn Sale):** lượng review gấp khoảng 4 lần tuần thường; SASRec tăng (0.184), EASE giảm
  (0.108). Đây là loại thay đổi mà giám sát online bắt được nhưng điểm offline không thấy.
- Dashboard (render headless bằng `streamlit.testing`) hiện đủ 5 hệ, cột hit game lạnh khớp đáp án.

![Dashboard lúc producer đang phát 5.000 review/s (bản v3)](img/stream-dashboard.png)

*Ảnh chụp lúc chạy live với bộ v3 (đã qua 1,07 triệu review, tới ngày 26/11): game hot 3 ngày gần nhất, hit-rate theo
tuần (tuần sale vừa xuất hiện), throughput và độ trễ từng batch. Bố cục dashboard với v4.1 giống hệt, chỉ khác bộ hệ.*

### Bản v3 (10/12/2026, lịch sử)

Bộ đầu tiên gồm 4 mô hình (SASRec, EASE, Spark ALS, `pop_recent`) trên 100k user đánh giá của v3. `check_reference.py`
in `OK: exact match` cho cả 4 mô hình và từng tuần, trong ba kịch bản: (1) phát hết rồi chạy `--once` (46 batch);
(2) **kill job giữa chừng** (`docker kill` ở batch 13) rồi chạy lại: job resume từ batch 13, không mất, không trùng;
(3) **live**: job chạy liên tục trong khi producer phát 5.000 review/s.

| Mô hình | Sự kiện được tính | Hit | Hit-rate online | Recall@20 offline (test B) |
|---|---|---|---|---|
| SASRec | 160.151 | 28.991 | 0.1810 | 0.2187 |
| EASE | 160.151 | 22.436 | 0.1401 | 0.1579 |
| ALS | 160.151 | 18.271 | 0.1141 | 0.1303 |
| pop_recent | 160.151 | 18.116 | 0.1131 | 0.1456 |

Hit-rate online thấp hơn Recall@20 offline, vì offline chỉ chấm user/game "warm" và lấy trung bình theo user, còn luồng
tính theo từng review và có cả game mới ra. Thứ tự SASRec > EASE > ALS giữ nguyên.

## 3. Benchmark

Đo với bộ v3 (4 mô hình, 400.000 dòng top-20). Throughput và độ trễ do chi phí cố định của mỗi micro-batch
quyết định, không phụ thuộc bộ hệ; lần chạy v4.1 ở mục 2 cho tốc độ tương đương hoặc nhanh hơn.

`uv run --group stream python -m streaming.benchmark --rates 100,1000,5000 --seconds 90` (thêm một vòng 20.000/s × 30 s).
Mỗi rate: topic mới, job chạy liên tục, producer phát `rate × seconds` review, đợi job xử lý hết. Job ghi output vào
`/tmp` trong container (xem mục 4). CPU 100% = 1 luồng.

| Rate đặt (review/s) | Review | Batch | Producer thực | End-to-end | Thời gian batch TB | p50 độ trễ | p95 độ trễ | CPU job TB / max | RAM job max | CPU Kafka TB | RAM Kafka max |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 100 | 9.000 | 135 | 99 | 96 | 0,44 s | 0,77 s | 1,99 s | 140% / 226% | 2,8 GiB | 18% | 679 MiB |
| 1.000 | 90.000 | 150 | 986 | 963 | 0,38 s | 0,68 s | 1,88 s | 154% / 300% | 1,9 GiB | 27% | 700 MiB |
| 5.000 | 450.000 | 134 | 4.935 | 4.819 | 0,44 s | 0,76 s | 1,87 s | 148% / 245% | 2,8 GiB | 30% | 696 MiB |
| 20.000 | 600.000 | 34 | 19.293 | 18.044 | 0,66 s | 1,0 s | 5,1 s | 217% / 450% | 1,6 GiB | 18% | 633 MiB |

- Từ 100 đến 5.000 review/s, job theo kịp hoàn toàn. Độ trễ gần như không đổi (p50 ≈ 0,7 s, p95 ≈ 1,9 s) vì nó bị
  chi phối bởi chi phí cố định của mỗi micro-batch (~0,4 s: đọc Kafka, join top-20, ghi 3 file Parquet), không phải
  bởi lượng dữ liệu. Batch được kích hoạt liên tục nên độ trễ ≈ thời gian chờ batch hiện tại xong + thời gian batch kế.
- Ở 20.000 review/s job vẫn xử lý được ~18.000/s nhưng p95 tăng lên 5,1 s: gần ngưỡng bão hoà của `local[2]`.
  Chạy `--once` trên backlog đầy (batch 50.000 dòng) cho 11.000–16.000 review/s (ghi qua bind mount).
- "Độ trễ" là từng batch tính p50/p95 trên các review của nó, rồi gộp các batch theo trọng số số dòng; đây là xấp xỉ
  sát của p50/p95 trên từng review.
- RAM của job (1,6–2,9 GiB) chủ yếu là JVM driver 2 GB và bảng top-20 cache; Kafka dùng ~700 MiB trong giới hạn 1 GiB.

## 4. Hạn chế và ghi chú

- **Docker Desktop (Windows/macOS):** ghi `data/stream/` qua bind mount tốn thêm khoảng 4 s mỗi batch (đã đo: cùng
  luồng 200 review/s, p50 ≈ 1 s khi ghi trong container và ≈ 11 s qua bind mount; chuyển riêng checkpoint vào container
  không đỡ). Vì vậy benchmark ghi trong container. Demo live trên Windows (dashboard đọc bind mount) có p50 ≈ 5–6 s,
  p95 ≈ 7–8 s ở 5.000 review/s. Trên Ubuntu, bind mount là native nên không có chi phí này.
- Mỗi batch ghi 3 thư mục nhỏ, nên chạy lâu sẽ có nhiều file nhỏ. Với 2 tháng replay chỉ là vài trăm thư mục; chạy
  thật thì cần job gộp (compaction) định kỳ hoặc ghi vào bảng Delta/Postgres.
- Top-20 là ảnh chụp tĩnh ngày 01/11/2022; streaming chỉ tra cứu và đo, không tính lại gợi ý.
