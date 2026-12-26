# SteamRec: bối cảnh và hướng dẫn chạy

File này dành cho người nhận bài và công cụ AI họ dùng để đọc repo. Nội dung gồm bối cảnh đồ án, cách cài đặt, cách kiểm chứng số liệu
và những phần không chạy lại được trên một máy thường. Giới thiệu chung ở `README.md`.

## Bối cảnh

- Đồ án môn Công nghệ dữ liệu lớn, lớp IE212.R12, Trường Đại học Công nghệ Thông tin, ĐHQG TP.HCM. Giảng viên TS. Hà Minh Tân.
- Nhóm 11: Nguyễn Anh Quân 23521259, Trần Hải Đông 23520300. Phân công ở `README.md`.
- Bài toán: từ lịch sử review trên Steam trước một cutoff, trả về 20 game người dùng chưa review, xếp theo khả năng họ sẽ thích.
- Dữ liệu gốc: [Game Recommendations on Steam](https://www.kaggle.com/datasets/antonkozyriev/game-recommendations-on-steam), phiên bản 28,
  41.2 triệu review.
- Dữ liệu không nằm trong repo. Demo, web và streaming dùng kết quả đã tính sẵn, gọi là serving bundle, tải từ
  [Hugging Face](https://huggingface.co/datasets/paingoat/steam-rec-demo). Không cần tải bộ Kaggle để chạy chúng.

## Cài đặt

| Muốn chạy | Cần có |
|---|---|
| Demo dòng lệnh, API web, kiểm tra hit-rate | [uv](https://docs.astral.sh/uv/), mạng để tải khoảng 75 MB. uv tự cài Python 3.13 |
| Unit test, pipeline trên dữ liệu tổng hợp | Thêm Java 17, khoảng 3 GB RAM trống |
| Giao diện web | Thêm Node.js 20.9 trở lên |
| Kafka và Structured Streaming | Thêm Docker, khoảng 5 GB RAM trống |
| Spark cluster và Airflow | Thêm Docker, khoảng 6 GB RAM trống |

Các lệnh chạy từ thư mục gốc của repo, trên Linux hoặc macOS. Trên Windows nên dùng WSL.

## Chạy và kết quả mong đợi

Các mức độc lập với nhau, xếp từ nhẹ tới nặng.

**1. Demo và kiểm tra hit-rate, vài phút, chủ yếu là thời gian tải**

```bash
uv sync
uv run --with huggingface_hub python scripts/demo/fetch_serving.py
uv run steam-rec demo --env demo --user-id 1330009
uv run python scripts/demo/recompute_hit_rate.py
```

- Script tải kiểm SHA-256 từng file rồi in `14 models, default h1`.
- Demo in danh sách bắt đầu bằng The Evil Within, DARK SOULS III, Resident Evil Village.
- `recompute_hit_rate.py` tính lại hit-rate từ review gốc, độc lập với code streaming. Dòng cuối phải là
  `OK: 14 systems match the manifest`.

Nếu máy không có mạng, chép dữ liệu nhận riêng vào `data/serving/v4.1/` và `data/replay/`, rồi bỏ qua lệnh tải.

**2. Test, khoảng 1 phút**

```bash
uv sync --group dev --group web
uv run ruff check
uv run pytest -q
```

Kết quả của nhóm: 133 test qua, 3 test bỏ qua vì cần `torch`, `streamlit` hoặc `airflow`, là các thư viện không nằm trong nhóm cài ở trên.
Test đánh dấu `integration` cần object store đang chạy nên mặc định không được chọn.

**3. Toàn bộ pipeline Spark trên dữ liệu tổng hợp, dưới 1 phút, không cần Docker hay Kaggle**

```bash
export STEAM_REC_DRIVER_MEMORY=1g
uv run steam-rec fixture
uv run steam-rec ingest --env demo --raw-dir data/fixture/raw
uv run steam-rec run all --env demo --scale fixture --run-id fixture-demo
```

Dữ liệu gồm 2,000 người dùng, 300 game và khoảng 40 nghìn review. Lệnh cuối chạy silver, gold, train, evaluate, recommend. Chạy lại lần nữa
thì cả năm stage được bỏ qua. Kết quả nằm ở `data/lake/`: kiểm tra chất lượng dữ liệu trong `artifacts/fixture-demo/dq/`, metric trong
`artifacts/fixture-demo/metrics/`. Mục đích là chứng minh pipeline chạy thông; metric ở đây không có ý nghĩa về chất lượng mô hình.

**4. Web**

Theo mục Web của `README.md`. API có tài liệu tại `http://localhost:8000/docs`. Đăng nhập bằng `1330009`: người dùng này có bốn gợi ý trúng,
được đánh dấu bằng ruy băng vàng. Thiếu `web/frontend/.env.local` thì giao diện chạy bằng dữ liệu giả và hiện nhãn Mock data.

**5. Kafka và Structured Streaming**

Theo mục Streaming của `README.md`. `streaming.check_reference` phải in `OK: exact match`. Muốn chạy lại từ đầu thì xoá cả `data/stream/` và
topic, xem `streaming/README.md`.

**6. Spark cluster và Airflow**

Theo `docs/infra.md`. `scripts/infra/up.sh` tự sinh mật khẩu vào `infra/.env` và từ chối khởi động khi thiếu RAM.

## Tìm phần nào ở đâu

| Nội dung | Code | Kết quả, tài liệu |
|---|---|---|
| Thu thập dữ liệu, Bronze | `src/steam_rec/ingestion/` | `docs/data-contracts.md` |
| Silver, data quality check | `src/steam_rec/pipelines/silver.py`, `dq.py` | `docs/data-contracts.md` |
| Gold, k-core, chia theo thời gian | `pipelines/gold.py`, `features/splits.py` | `reports/eda_time_split.md` |
| EDA | `pipelines/eda.py`, `eda_time.py` | `reports/eda.md`, `reports/eda/` |
| Mô hình | `src/steam_rec/models/` | `reports/benchmark_v3.md` cho hyperparameter |
| Fusion, đánh giá, bootstrap | `pipelines/eval_v4.py`, `evaluation/` | `reports/benchmark_v4.md`, `reports/v4/metrics.json` |
| Serving bundle | `pipelines/serving_v41.py`, `src/steam_rec/serving/` | `docs/data-contracts.md` |
| Web | `web/backend/`, `web/frontend/` | `docs/web-demo.md` |
| Streaming | `streaming/`, `infra/stream/` | `docs/streaming-kafka.md`, `docs/streaming-report.md` |
| Spark cluster, Airflow | `infra/compose.yaml`, `infra/airflow/dags/` | `docs/infra.md` |
| Chạy trên Colab | `scripts/colab/` | `docs/runbook-colab.md` |

## Cần biết khi đọc số liệu

- **Fusion** có ID `h1` trong code, bundle và URL. Báo cáo benchmark ghi là `H1_rrf(sasrec+0.25·ease+0.0·tt)`. Đây là một hệ duy nhất.
- Bảng kết quả chính lấy từ `reports/v4/metrics.json`, khoá `B`. Protocol A học trên train, dùng để chọn cấu hình trên val. Protocol B học lại
  trên train cộng val rồi chấm trên test.
- `reports/benchmark.md` và `reports/benchmark_v3.md` là các lần chạy trước. Chúng khác tập target hoặc khác cách chia, nên không so trực tiếp với v4.
- View warm chỉ chấm game có trong index CF, cold chỉ chấm game ngoài index, full chấm cả hai. NDCG@20 cold bằng 0 của Fusion, SASRec, EASE và ALS
  là đúng thiết kế, vì các hệ này chỉ xếp hạng game trong index.
- Hit-rate khi replay tính theo từng review, còn Recall@20 tính trung bình theo người dùng, nên hai con số khác nhau.
- `benchmark_v4.md` liệt kê cả các cách kết hợp chỉ dùng để thử nghiệm. Hệ thống phục vụ 14 hệ ghi trong `manifest.json`.
- Trong 185 cấu hình thử trên val, quy tắc chọn trả về một biến thể hơn Fusion khoảng 0.00001 NDCG@20 full. Nhóm coi là hoà và giữ Fusion vì
  đơn giản hơn. Chi tiết ở `reports/v4/hybrid_val.json`.

## Không chạy lại được trên một máy thường

- **Huấn luyện đầy đủ.** Bước Spark chạy trên máy ảo Colab 8 vCPU, RAM lớn; SASRec, EASE và Two-Tower chạy trên GPU A100. Lệnh `steam-rec run` chặn
  mức `dev` và `full` ở môi trường `local` để tránh treo máy. Kết quả của lần chạy đầy đủ được lưu trong `reports/`.
- **Trọng số mô hình** không nằm trong repo hay trên Hugging Face. Bundle chỉ chứa danh sách gợi ý đã tính sẵn; SHA-256 của trọng số SASRec ghi ở
  `reports/v4/sasrec_B.json`.
- `scripts/colab/overnight.sh`, `.colab.conf` và `scripts/local/guard.sh` gắn với tài khoản Colab và máy của nhóm. Chúng được giữ để cho thấy cách nhóm
  đã chạy, không cần dùng khi kiểm tra bài.

## Hạn chế đã biết

- Fusion chưa gợi ý được cold item. Người dùng ngoài 100 nghìn người trong bundle nhận danh sách phổ biến hoặc gợi ý theo tag.
- Gợi ý được tính theo batch. Việc xếp lại danh sách khi có event trên web dựa vào quy tắc, không chạy lại mô hình, và chỉ tăng hit-rate top-10 từ
  0.1082 lên 0.1089.
- Đánh giá dựa trên một cửa sổ test duy nhất, chưa có A/B test với người dùng thật. Spark cluster và Kafka mới chạy trên một máy.
- Bảng throughput theo nhiều tốc độ gửi trong `docs/streaming-report.md` đo với bốn mô hình. Riêng mức 5,000 review/giây đã đo lại với đủ 14 hệ.
