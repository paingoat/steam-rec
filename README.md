# SteamRec

[![CI](https://github.com/paingoat/steam-rec/actions/workflows/ci.yml/badge.svg)](https://github.com/paingoat/steam-rec/actions/workflows/ci.yml)
![Python 3.13](https://img.shields.io/badge/python-3.13-3776AB?logo=python&logoColor=white)
![PySpark 4.0.5](https://img.shields.io/badge/pyspark-4.0.5-E25A1C?logo=apachespark&logoColor=white)
![Next.js 16](https://img.shields.io/badge/next.js-16-000000?logo=nextdotjs&logoColor=white)

SteamRec là hệ thống gợi ý game trên Steam, xây dựng trên 41.2 triệu review. Dữ liệu thô được xử lý bằng Spark, dùng để
huấn luyện và so sánh 14 hệ gợi ý, rồi phục vụ qua một trang web mô phỏng cửa hàng Steam. Chất lượng gợi ý được kiểm
chứng lại bằng cách phát lại hai tháng review qua Kafka.

![Trang gợi ý của người dùng 1330009](docs/img/web-discover.jpg)

## Thông tin đồ án

**SteamRec: Hệ thống đề xuất trò chơi trên nền tảng Steam ứng dụng công nghệ xử lý dữ liệu lớn**

Đồ án môn Công nghệ dữ liệu lớn, lớp IE212.R12, Trường Đại học Công nghệ Thông tin, ĐHQG TP.HCM.
Giảng viên: TS. Hà Minh Tân. Nhóm 11:

| MSSV | Họ tên | Phần việc chính |
|---|---|---|
| 23521259 | Nguyễn Anh Quân | Batch processing và huấn luyện mô hình: data lake, pipeline Spark, Airflow, giao thức đánh giá, iALS, EASE, SASRec, Two-Tower, Fusion |
| 23520300 | Trần Hải Đông | Streaming processing và web: Kafka, Structured Streaming, dashboard, serving, FastAPI, Next.js, các baseline Popularity, Spark ALS, content-based |

## Kiến trúc

![Kiến trúc tổng thể của SteamRec](docs/img/architecture.png)

- **Batch.** Dữ liệu đi qua ba layer Bronze, Silver, Gold trên object store tương thích S3. Các mô hình Spark chạy cùng
  cụm với bước ELT, các mô hình cần GPU chạy trên Google Colab.
- **Serving.** Kết quả của phần batch là một serving bundle chứa top-20 tính sẵn của 14 hệ cho 100 nghìn người dùng. Web
  chỉ đọc bundle nên không cần Spark hay GPU.
- **Streaming.** Kafka phát lại review của giai đoạn test, Spark Structured Streaming đối chiếu từng review với cùng
  bundle đó để tính hit-rate, game đang hot, throughput và latency.

## Dữ liệu

Nguồn chính là bộ [Game Recommendations on Steam](https://www.kaggle.com/datasets/antonkozyriev/game-recommendations-on-steam)
trên Kaggle, phiên bản 28: 41,154,794 review của 13.8 triệu người dùng cho 37,610 game, từ 10/2010 đến 12/2022.
Mô tả, genre và tag còn thiếu được bổ sung từ [Steam Games Dataset](https://huggingface.co/datasets/FronkonGames/steam-games-dataset)
và [SteamSpy](https://steamspy.com).

Dữ liệu được chia theo hai cutoff chung cho mọi người dùng, để mô hình không nhìn thấy tương tác tương lai:

| Train | Val | Test |
|---|---|---|
| trước 01/09/2022 | 01/09 đến 31/10/2022 | 01/11 đến 31/12/2022 |

Sau khi lọc k-core, tập train còn 21.4 triệu tương tác tích cực của 3.0 triệu người dùng trên 30,715 game. Phân tích dữ
liệu và cách chọn cutoff nằm ở [`reports/eda.md`](reports/eda.md) và [`reports/eda_time_split.md`](reports/eda_time_split.md).

## Kết quả

Hệ mặc định là **Fusion**, kết hợp danh sách của SASRec và EASE bằng weighted reciprocal rank fusion với trọng số 1.0 và
0.25. Bảng dưới là kết quả trên tập test, sau khi các mô hình được học lại trên train và val:

| Hệ | NDCG@20 warm | NDCG@20 full | NDCG@20 cold | Recall@20 full | Hit-rate khi replay |
|---|---:|---:|---:|---:|---:|
| **Fusion** | **0.1004** | **0.0855** | 0 | **0.1884** | **0.1692** |
| SASRec | 0.0978 | 0.0833 | 0 | 0.1853 | 0.1638 |
| EASE | 0.0703 | 0.0601 | 0 | 0.1341 | 0.1269 |
| Two-Tower | 0.0662 | 0.0574 | 0.0061 | 0.1262 | 0.1176 |
| iALS | 0.0594 | 0.0508 | 0 | 0.1123 | 0.1055 |
| Spark ALS | 0.0583 | 0.0498 | 0 | 0.1115 | 0.1040 |
| Popularity 30 ngày, catalog mở rộng | 0.0331 | 0.0842 | **0.3471** | 0.1448 | 0.1165 |
| CB TF-IDF | 0.0205 | 0.0174 | 0 | 0.0390 | 0.0365 |

View warm chỉ chấm game đã có trong tập train, cold chỉ chấm game chưa có, full chấm tất cả. View warm và full mỗi view
gồm 100 nghìn người dùng, cold gồm 86,345. Hit-rate tính trên 153,695 review tích cực được phát lại qua Kafka.

- Fusion hơn SASRec 0.0022 NDCG@20 trên view full, khoảng tin cậy 95% là [0.0017, 0.0028]. Trọng số được chọn trên val;
  trong 185 cấu hình đã thử, không cấu hình nào hơn Fusion quá 0.00001, nên nhóm giữ Fusion vì đơn giản hơn.
- Khi tính cả game mới, điểm của các mô hình collaborative filtering giảm khoảng 15%. Fusion hiện chưa gợi ý được cold
  item, đây là hạn chế lớn nhất của hệ thống.
- Popularity 30 ngày gần bằng Fusion trên view full nhờ game mới phát hành, nhưng danh sách này cũ đi nhanh: hit-rate mất
  khoảng một nửa sau năm tuần, trong khi Fusion gần như không giảm.

Kết quả đầy đủ của mọi hệ, kèm khoảng tin cậy: [`reports/benchmark_v4.md`](reports/benchmark_v4.md). Trong code
và bundle, Fusion có ID là `h1`; bảng benchmark ghi hệ này là `H1`.

## Chạy thử

Cần [uv](https://docs.astral.sh/uv/) và kết nối mạng để tải khoảng 75 MB dữ liệu từ
[Hugging Face](https://huggingface.co/datasets/paingoat/steam-rec-demo). Không cần tài khoản, Docker, Spark hay GPU.

```bash
uv sync
uv run --with huggingface_hub python scripts/demo/fetch_serving.py
uv run steam-rec demo --env demo --user-id 1330009
```

```text
# precomputed:h1  (run 20261207T160150Z-1aed5df-v3full)
  1. The Evil Within          app=268050   Very Positive            [Horror, Survival Horror, ...]
  2. DARK SOULS™ III          app=374320   Very Positive            [Souls-like, Dark Fantasy, ...]
  3. Resident Evil Village    app=1196590  Overwhelmingly Positive  [Survival Horror, Horror, ...]
  4. The Evil Within 2        app=601430   Very Positive            [Horror, Survival Horror, ...]
```

Đổi hệ gợi ý bằng `--model`, ví dụ `--model sasrec`. Với người dùng mới, thay `--user-id` bằng tag yêu thích:

```bash
uv run steam-rec demo --env demo --tags "RPG,Open World"
```

## Web

Trang web cho phép chuyển qua lại giữa 14 hệ, xem lý do của từng gợi ý, tìm game theo tag và xem lịch sử chơi. Khi người
dùng bấm *I just played this*, danh sách được xếp lại theo event mới nhất.

```bash
# terminal 1, API tại http://localhost:8000/docs
uv run --group web uvicorn main:app --app-dir web/backend --port 8000

# terminal 2, giao diện tại http://localhost:3000
cd web/frontend
echo "NEXT_PUBLIC_API_URL=http://localhost:8000" > .env.local
npm ci && npm run dev
```

Đăng nhập bằng mã người dùng, ví dụ `1330009`, không cần mật khẩu. Chi tiết: [`web/README.md`](web/README.md).

## Streaming

Cần Docker và dữ liệu đã tải ở phần Chạy thử.

```bash
scripts/infra/net.sh
docker compose -f infra/stream/docker-compose.yml up -d
uv run --group stream python -m streaming.producer --rate 0
docker compose -f infra/stream/docker-compose.yml run --rm stream-job --once
uv run python -m streaming.check_reference
uv run --group stream streamlit run streaming/dashboard.py
```

`check_reference` so số hit của từng hệ với kết quả tính độc lập từ file gốc và phải in `OK: exact match`. Khi phát đều
5,000 review/giây với đủ 14 hệ trên một laptop, job luôn theo kịp, median của p50 latency là 0.70 giây và của p95 là 0.96
giây. Chi tiết: [`streaming/README.md`](streaming/README.md) và [`docs/streaming-report.md`](docs/streaming-report.md).

## Pipeline

Chạy trọn pipeline trên dữ liệu tổng hợp, dưới một phút, chỉ cần Java 17:

```bash
export STEAM_REC_DRIVER_MEMORY=1g
uv run steam-rec fixture
uv run steam-rec ingest --env demo --raw-dir data/fixture/raw
uv run steam-rec run all --env demo --scale fixture --run-id fixture-demo
```

Với dữ liệu thật cần thêm Docker. Nếu Kaggle yêu cầu đăng nhập, đặt khoá API ở `~/.kaggle/kaggle.json`.

```bash
scripts/infra/up.sh                       # object store SILO, tự sinh mật khẩu ở lần chạy đầu
uv run steam-rec ingest                   # tải dữ liệu Kaggle vào Bronze
uv run steam-rec ingest-meta              # bổ sung metadata
uv run steam-rec run all --scale smoke    # Silver, Gold, huấn luyện, đánh giá, sinh gợi ý
```

Mức `smoke` chỉ huấn luyện trên một mẫu nhỏ, nhưng bước Silver vẫn đọc toàn bộ file review hơn 2 GB nên cần máy còn nhiều RAM
trống. Mỗi stage ghi dấu hoàn thành, nên chạy lại với cùng `--run-id` sẽ bỏ qua phần đã xong. Pipeline cũng chạy được trên cụm
Spark standalone và Airflow bằng Docker, xem [`docs/infra.md`](docs/infra.md). Lần chạy trên toàn bộ dữ liệu và các mô hình
GPU dùng Google Colab, xem [`docs/runbook-colab.md`](docs/runbook-colab.md).

![DAG của pipeline trên Airflow](docs/img/airflow-dag.png)

## Cấu trúc repo

```text
src/steam_rec/   pipeline batch: ingestion, Silver, Gold, mô hình, đánh giá, serving
streaming/       producer, job Structured Streaming, kiểm tra kết quả, dashboard, benchmark
web/             backend FastAPI và frontend Next.js
infra/           Docker Compose cho SILO, Spark, Airflow, web và Kafka
configs/         cấu hình theo môi trường, quy mô dữ liệu và mô hình
scripts/         chạy hạ tầng, chạy trên Colab, tải và phát hành serving bundle
tests/           unit test, integration test và test streaming
docs/            tài liệu kỹ thuật
reports/         kết quả EDA và benchmark, kèm số liệu gốc dạng JSON
```

## Kiểm thử

```bash
uv sync --group dev --group web
uv run ruff check
uv run pytest
```

## Tài liệu

- [Bối cảnh và hướng dẫn kiểm tra](CLAUDE.md): cài đặt theo từng mức, kết quả mong đợi, cách đọc số liệu, hạn chế
- [Data contracts](docs/data-contracts.md): schema các layer, quy tắc chia dữ liệu, định nghĩa metric và serving bundle
- [Hạ tầng](docs/infra.md): Spark, Airflow, SILO và web bằng Docker
- [Streaming](docs/streaming-kafka.md): đặc tả luồng sự kiện và hit-rate tham chiếu của 14 hệ
- [Web demo](docs/web-demo.md): cách web đọc bundle, giải thích gợi ý và xếp lại danh sách

Đồ án phục vụ mục đích học tập, không liên kết với Valve Corporation. Steam và hình ảnh các game thuộc về chủ sở hữu tương ứng.
