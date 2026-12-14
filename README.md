# steam-rec

**Hệ thống gợi ý game Steam theo lô (batch), có kiểm chứng online.** Spark ELT chạy trên lake Bronze → Silver → Gold.
Các model collaborative filtering (SASRec, EASE) được huấn luyện trên GPU rồi trộn thành hệ hybrid **H1**. Đánh giá dùng
một global temporal split không rò rỉ, với ba view warm / full / cold. Top-20 tính sẵn được phục vụ qua demo offline,
web app Next.js + FastAPI, và được kiểm lại bằng cách phát lại review qua Kafka + Spark Structured Streaming.

![Python](https://img.shields.io/badge/python-3.13-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-4.0.5-E25A1C?logo=apachespark&logoColor=white)
![PyTorch](https://img.shields.io/badge/models-PyTorch%20(GPU)-EE4C2C?logo=pytorch&logoColor=white)
![Kafka](https://img.shields.io/badge/streaming-Kafka%20KRaft-231F20?logo=apachekafka&logoColor=white)
![uv](https://img.shields.io/badge/deps-uv-DE5FE9)
![Tests](https://img.shields.io/badge/tests-pytest-0A9EDC?logo=pytest&logoColor=white)
![Demo data](https://img.shields.io/badge/demo%20data-HF%20Hub-FFD21E?logo=huggingface&logoColor=black)

| | |
|---|---|
| **Dữ liệu** | Kaggle *Game Recommendations on Steam* v28: 41.2M review, 14.3M user, 50.9k game (10/2010 → 12/2022) |
| **Hệ mặc định (v4.1)** | **H1 = SASRec + 0.25·EASE**, trộn bằng weighted RRF. Phương án C: thêm 1 slot "game mới đang hot" (`h1_new_hot`), bật bằng cờ |
| **Model đã thử** | SASRec, EASE, Two-Tower (GPU, Colab A100) · iALS · Spark ALS, popularity, CB TF-IDF · CB MiniLM · popularity 30 ngày |
| **Kết quả offline** | H1 test ndcg@20 **warm 0.1004 / full 0.0855** (100k user, protocol B), hơn SASRec +0.0022 full [CI 95% +0.0017; +0.0028], gấp khoảng 1.7 lần Spark ALS (warm 0.0581) |
| **Kết quả online** | Phát lại 2 tháng test qua Kafka: hit-rate H1 **0.1692** > SASRec 0.1638 > EASE 0.1269; H1 + slot new-hot **0.1974** |
| **Quy mô** | 21.4M tương tác train × 3.0M user × 30.7k game; Spark ELT ≈ 30 phút trên một VM 8 vCPU; v3 + v4 tốn 22.2 + 19.8 CU Colab |
| **Phục vụ** | Serving bundle v4.1: top-20 tính sẵn của 15 hệ (100k user, chụp ngày 01/11/2022, chọn hệ trên web), cold-start theo tag/genre, fallback popularity, "Because You Played X" (hàng xóm EASE), lịch sử chơi, re-rank theo rule từ event Kafka; không cần Spark hay GPU khi phục vụ |

---

## Mục lục
- [Kiến trúc](#kiến-trúc)
- [Kết quả](#kết-quả)
- [Phương pháp đánh giá](#phương-pháp-đánh-giá)
- [Bắt đầu nhanh: demo trong 4 lệnh](#bắt-đầu-nhanh-demo-trong-4-lệnh)
- [Web app](#web-app)
- [Streaming (Kafka)](#streaming-kafka)
- [Chạy pipeline](#chạy-pipeline)
- [Cấu trúc repo](#cấu-trúc-repo)
- [Kiểm thử và chất lượng code](#kiểm-thử-và-chất-lượng-code)
- [Nguyên tắc kỹ thuật](#nguyên-tắc-kỹ-thuật)
- [Lộ trình](#lộ-trình)
- [Nguồn dữ liệu và miễn trừ](#nguồn-dữ-liệu-và-miễn-trừ)

## Kiến trúc

```mermaid
flowchart LR
    K[Kaggle v28<br/>CSV / JSON] --> B[Bronze<br/>bất biến + manifest SHA-256]
    M[HF FronkonGames<br/>+ tag SteamSpy] --> B
    B --> S[Silver<br/>làm sạch · dedup · data quality check]
    S --> G[Gold<br/>global temporal split · k-core trên train · id map]
    G --> T[Train<br/>Spark: popularity · ALS · CB<br/>GPU: SASRec · EASE · Two-Tower]
    T --> E[Evaluate v4<br/>warm / full / cold · paired bootstrap]
    E --> H[Hybrid H1<br/>weighted RRF + slot new-hot]
    H --> X[Serving bundle v4.1<br/>top-20 của 15 hệ + catalog mở rộng]
    X --> HF[(HF Hub<br/>dataset public)]
    HF --> D[Demo / Web app<br/>pyarrow + numpy]
    HF --> P[Kafka replay<br/>review giai đoạn test]
    P --> SS[Spark Structured Streaming<br/>game hot · hit-rate · latency]
```

- **Lưu trữ.** Lake nằm trên object store tương thích S3 ([PGSTY SILO](infra/compose.yaml), chạy Docker local) hoặc
  trên filesystem thường (`--env demo`). Mọi bảng Silver/Gold và artifact đều gắn với một `run_id`
  (`<timestamp UTC>-<git sha>-<hash config>`). Mỗi stage ghi marker `_SUCCESS`, nên chạy lại sẽ tiếp tục từ chỗ dừng.
- **Tính toán.** Spark `local[*]` trên VM Google Colab CPU high-mem cho ELT và các model Spark. Các model GPU (SASRec,
  EASE, Two-Tower) và bước đánh giá v4 chạy trên Colab A100. Mỗi phase checkpoint lên Drive (xem
  [`docs/runbook-colab.md`](docs/runbook-colab.md)).
- **Phục vụ.** `steam_rec.serving.demo.Demo` đọc top-20 của v4.1 (`data/replay/`), catalog, ma trận CB tag và
  popularity bằng pyarrow/numpy. Mỗi lần tra mất khoảng 2 ms, chạy hoàn toàn offline.
- **Streaming.** Kafka (KRaft) phát lại review giai đoạn test như event thời gian thực. Spark Structured Streaming đếm
  game hot, tính hit-rate theo hệ và theo tuần, đo throughput và latency (xem [Streaming](#streaming-kafka)).

## Kết quả

### Các hệ chính (v4.1)

Run `20261207T160150Z-1aed5df-v3full`. Test (11–12/2022), protocol B (refit trên train + val), chạy **một lần** sau
khi đã chọn cấu hình trên validation. Chỉ số là ndcg@20 theo view; Δ là paired bootstrap 1000 lần theo user, so với
SASRec. Hit-rate online lấy từ lần phát lại Kafka (153,695 review tích cực của 100k user).

| Hệ | warm | full | cold | full recall@20 | Δ full so với SASRec [CI 95%] | hit-rate online |
|---|---:|---:|---:|---:|---|---:|
| SASRec | 0.0978 | 0.0833 | 0.0000 | 0.1853 | — | 0.1638 |
| **H1 = SASRec + 0.25·EASE (RRF)** | **0.1004** | 0.0855 | 0.0000 | 0.1884 | +0.0022 [+0.0017, +0.0028] | 0.1692 |
| H1 + 1 slot new-hot (`h1_new_hot`) | 0.0986 | **0.0943** | 0.0640 | **0.2258** | **+0.0110 [+0.0104, +0.0117]** | **0.1974** |
| EASE | 0.0703 | 0.0601 | 0.0000 | 0.1341 | -0.0232 [-0.0243, -0.0221] | 0.1269 |
| Popularity 30 ngày, có game mới (`pop_recent_ext`) | 0.0331 | 0.0842 | **0.3471** | 0.1448 | +0.0009 [-0.0010, +0.0027] | 0.1165 |
| Two-Tower (content cho game lạnh) | 0.0662 | 0.0574 | 0.0061 | 0.1262 | -0.0259 [-0.0269, -0.0248] | — |
| CB MiniLM kNN (`cb_emb_ext`) | 0.0122 | 0.0123 | 0.0111 | 0.0286 | -0.0710 [-0.0722, -0.0698] | — |

Kết luận chính ([`reports/v4-tom-tat.md`](reports/v4-tom-tat.md)):

1. **Đưa game lạnh vào đánh giá thì mọi model CF giảm khoảng 15%** (SASRec: 0.0978 warm → 0.0833 full). 16% target
   test là game mới phát hành, và CF không gợi ý được game chưa có trong index.
2. **Model content không giải được bài toán game lạnh.** Năm model content (TF-IDF, MiniLM kNN, ba biến thể Two-Tower)
   đạt tối đa cold 0.012. Trong khi đó, chỉ đếm "game mới đang hot" đã đạt cold 0.347.
3. **H1 là hệ warm tốt nhất.** H1 hơn SASRec một chút nhưng có ý nghĩa thống kê ở mọi view. Bước chọn trên val
   (185 cấu hình) cho H1, và các biến thể mới chỉ hoà với H1 (ví dụ `H5_adaptive:new_hot90(2)`, cùng val full 0.1010).
   Hệ mặc định là H1.
4. **Slot new-hot là phương án C (bật bằng cờ).** Trên test, slot này tăng full +0.0110, nhưng val không xác nhận được
   lợi ích, vì lợi ích phụ thuộc vào chu kỳ retrain: index CF bị đóng băng 2 tháng trong kịch bản test. Online, lợi thế
   của slot giảm dần từ +0.060 ở tuần đầu xuống +0.003 ở tuần cuối, vì danh sách game hot cũng bị đóng băng.

Bảng đầy đủ (protocol A/B, cold-new/cold-tail, coverage, mọi hybrid):
[`reports/benchmark_v4.md`](reports/benchmark_v4.md). Nhật ký chạy: [`docs/runlog-v4.md`](docs/runlog-v4.md).

### Lịch sử các bản

| Bản | Nội dung | Kết quả chính (test) | Report |
|---|---|---|---|
| v2 | Spark: popularity, ALS, CB TF-IDF; global temporal split | ALS recall@20 0.1243, ndcg@20 0.0552 | [`benchmark.md`](reports/benchmark.md), [`benchmark_notes.md`](reports/benchmark_notes.md) |
| v3 | Thêm SASRec, EASE, iALS, Two-Tower, CB embedding (GPU); protocol A/B | SASRec ndcg@20 0.0980 so với ALS 0.0581 (protocol B) | [`benchmark_v3.md`](reports/benchmark_v3.md), [`runlog-v3.md`](docs/runlog-v3.md) |
| v4 / v4.1 | View warm/full/cold, CI 95%, hybrid, game lạnh | H1 mặc định, slot new-hot phương án C | [`benchmark_v4.md`](reports/benchmark_v4.md), [`v4-tom-tat.md`](reports/v4-tom-tat.md) |
| stream | Kafka replay top-20 của 15 hệ (serving bundle v4.1) | hit-rate khớp tuyệt đối đáp án cho cả 15 hệ | [`streaming-kafka.md`](docs/streaming-kafka.md), [`streaming-report.md`](docs/streaming-report.md) |

Kết quả v1 (leave-last-out theo từng user) **không so sánh trực tiếp** được với các bản trên.

## Phương pháp đánh giá

Số liệu offline phải phản ánh đúng những gì model gặp khi triển khai thật.

- **Global temporal split.** Mọi user dùng chung cutoff: train `< 2022-09-01` ≤ validation `< 2022-11-01` ≤ test
  (hết 2022-12-31). Leave-last-out theo từng user đã bị bỏ, vì nó làm rò rỉ tương tác tương lai của *user khác* vào
  train. Cutoff được chọn qua một EDA riêng ([`reports/eda_time_split.md`](reports/eda_time_split.md)): validation rơi
  vào giai đoạn lưu lượng bình thường, test bao trọn đợt Autumn Sale và Winter Sale.
- **k-core 3/5 chỉ trên cửa sổ train**, nên các giai đoạn giữ lại để đánh giá không ảnh hưởng tới tập user/game huấn luyện.
- **Protocol A và B.** A: fit trên train, chấm val và test. B: refit cấu hình đã chọn trên train + val rồi chấm test,
  giống cách deploy thật. Bảng chính dùng B.
- **Ba view.** *warm*: 100k user đánh giá, target nằm trong index CF. *full*: 100k user, mọi target. *cold*: 86,345 user,
  chỉ target là game ngoài index (item lạnh = game có trong catalog trước cutoff nhưng nằm ngoài item lõi). Từ v4, item
  lạnh được tính trong view full/cold, không bị bỏ ra như ở v2.
- **Metric nhiều target.** Target của mỗi user là toàn bộ review tích cực của họ trong cửa sổ. Recall@K = số hit /
  min(K, |target|); NDCG dùng thứ hạng lý tưởng của min(K, |target|) item.
- **Mask lịch sử.** Ứng viên gợi ý loại bỏ mọi game user đã review trước cutoff của cửa sổ.
- **Khoảng tin cậy.** Poisson bootstrap 1000 lần theo user; Δ giữa hai hệ là paired bootstrap trên cùng các lần lấy mẫu.
- **Test một lần.** Hyperparameter và hybrid được chọn trên validation; test chỉ chạy một lần. Các biến thể thiết kế
  sau khi đã thấy kết quả test v4.0 (H5, H6 `new_hot`, β > 1) được ghi rõ trong report, và bước chọn vẫn chỉ dùng val.

Data quality check (mức fail hoặc warn) chạy ở Silver: schema, trùng lặp, toàn vẹn khóa ngoại (`app_id`, `user_id`),
độ phủ metadata theo game và theo tương tác tích cực. Sau khi bổ sung metadata, 99.8% tương tác tích cực nằm trên game
có tag (dữ liệu v28 gốc chỉ có 48.8%). Data contract xem ở [`docs/data-contracts.md`](docs/data-contracts.md).

## Bắt đầu nhanh: demo trong 4 lệnh

Cần [uv](https://docs.astral.sh/uv/) và Python 3.13. Không cần Spark, Docker, GPU, tài khoản cloud hay token.

```bash
uv sync
uv run --with huggingface_hub python scripts/demo/fetch_serving.py  # ~60 MB -> data/serving/v4.1 (+ data/replay cho Kafka)
uv run steam-rec demo --env demo --user-id 671                       # H1 (mặc định)
```

```bash
uv run steam-rec demo --env demo --user-id 671 --model h1_new_hot -k 20   # bất kỳ hệ nào trong manifest (15 hệ)
uv run steam-rec demo --env demo --user-id 671 --model als_spark           # baseline Spark ALS (legacy, protocol B)
uv run steam-rec demo --env demo --tags "RPG,Open World"                  # cold-start theo tag (dùng được cả genre như g_rpg)
uv run steam-rec demo --env demo --user-id 1 --exclude 440,570            # user lạ: popularity, bỏ các game đã review
```

Script kiểm tra SHA-256. Bundle có 15 hệ (hybrid H1/H1 + new-hot, SASRec, EASE, iALS, Two-Tower, các model content,
popularity, và 3 baseline Spark v2 chạy lại theo protocol B), cùng một ảnh chụp ngày 01/11/2022, không có score.
Game nằm ngoài index CF (game mới ra) được đánh dấu `[new]`. API thư viện (`ServingDemo.for_user`, `for_new_user`)
và định dạng output được mô tả trong [`docs/web-demo.md`](docs/web-demo.md).

## Web app

Giao diện kiểu cửa hàng Steam, dùng chung `ServingDemo` (serving bundle v4.1):
- Discovery Feed hiện top-20 cá nhân, dropdown chọn 1 trong 15 hệ lấy từ manifest (mặc định H1; thêm model chỉ cần
  export bundle), và badge cho game mới ngoài index CF.
- Trang game kèm game tương tự (cả game mới) và nút "I just played this": event đi qua Kafka `steam.web.events`, feed
  bỏ game vừa chơi và đẩy game cùng thể loại lên (re-rank theo rule, không phải inference).
- Hai hàng "Because You Played X" kiểu Steam dưới top-20 (X = game chơi nhiều nhất và game review tích cực gần nhất,
  gợi ý = hàng xóm EASE của X), và trang lịch sử chơi mở từ menu tài khoản ở góc trên bên phải.
- Duyệt theo tag và genre, tìm game theo tên.
- Trang About trình bày benchmark của 15 hệ và hit-rate online, đọc từ manifest.

```bash
# sau phần Bắt đầu nhanh (data/serving/v4.1 đã có); thêm STEAM_REC_KAFKA=127.0.0.1:9094 để re-rank qua Kafka
uv run --group web uvicorn main:app --app-dir web/backend --port 8000      # API: http://localhost:8000/docs
cd web/frontend && npm install
echo "NEXT_PUBLIC_API_URL=http://localhost:8000" > .env.local
npm run dev                                                                # UI:  http://localhost:3000
```

Hoặc chạy bằng Docker: `scripts/infra/up.sh --build web` (xem [`docs/infra.md`](docs/infra.md)). User mẫu: `625`, `671`,
`1004`, `1125`. API contract, biến môi trường và ghi chú cho Windows xem ở [`web/README.md`](web/README.md),
[`web/backend/README.md`](web/backend/README.md) và [`web/frontend/README.md`](web/frontend/README.md).

## Streaming (Kafka)

Mô phỏng hệ thống chạy online: phát lại 2.28M review của giai đoạn test (01/11–31/12/2022) vào topic Kafka
`steam.reviews`. Spark Structured Streaming tra từng review với top-20 đã đóng băng ngày 01/11 để tính:
- game hot theo cửa sổ thời gian;
- hit-rate theo hệ và theo tuần;
- throughput và latency.

Gợi ý không được tính lại online.

```bash
uv run --with huggingface_hub python scripts/demo/fetch_serving.py
scripts/infra/net.sh                                                    # network ngoài steam-rec-net
docker compose -f infra/stream/docker-compose.yml up -d                 # kafka (KRaft) + kafka-ui (:8090)
uv run --group stream python -m streaming.producer --rate 0             # phát hết replay
docker compose -f infra/stream/docker-compose.yml run --rm stream-job --once
uv run python -m streaming.check_reference                              # phải in "OK: exact match"
uv run --group stream streamlit run streaming/dashboard.py              # dashboard: http://localhost:8501
```

- **Đúng.** Phát lại toàn bộ replay thì hit-rate của cả 15 hệ khớp tuyệt đối với đáp án tính offline (14/12).
- **Thứ tự.** Thứ tự offline vẫn giữ nguyên khi chạy online: H1 > SASRec > EASE (H1 hơn SASRec ở 8/9 tuần).
- **Throughput và latency.** Từ 100 đến 5,000 review/s, job theo kịp hoàn toàn (p50 ≈ 0.7 s, p95 ≈ 1.9 s). Ở 20,000
  review/s, job xử lý được khoảng 18,000/s và p95 tăng lên 5.1 s.

Chi tiết: [`streaming/README.md`](streaming/README.md), [`docs/streaming-kafka.md`](docs/streaming-kafka.md),
[`docs/streaming-report.md`](docs/streaming-report.md).

## Chạy pipeline

### Cài đặt local

Cần Python 3.13, Java 17+ và Docker.

```bash
uv sync
scripts/infra/up.sh            # SILO tại 127.0.0.1:9000 (console :9001), tạo bucket steam-rec; lần đầu tự sinh
                               # infra/.env (secret, không in ra) và .env (S3_* cho lệnh chạy trên host)
```

Thông tin đăng nhập Kaggle đọc từ `~/.kaggle/kaggle.json`, nằm ngoài repo. Hạ tầng Docker theo profile (SILO, Spark
standalone, Airflow, web) xem ở [`docs/infra.md`](docs/infra.md).

### Các lệnh

```bash
uv run steam-rec ingest                          # Kaggle v28 (cố định version) -> Bronze + manifest (chạy lại = no-op)
uv run steam-rec ingest-meta                     # HF FronkonGames + SteamSpy -> Bronze game_meta (chạy tiếp được)
uv run steam-rec run all --scale smoke           # silver -> gold -> train -> evaluate -> recommend (~2 phút)
uv run steam-rec run all --scale dev             # ~1M review (~5 phút)
uv run steam-rec run train --run-id <run_id>     # chạy tiếp: stage đã xong sẽ được bỏ qua
uv run steam-rec report                          # sinh lại reports/benchmark.md (v2)
uv run steam-rec eda-time                        # so sánh các cặp cutoff -> reports/eda/eda_time_split.json
```

Các mức quy mô (`smoke`, `dev`, `full`) và grid model nằm trong [`configs/`](configs). Xem cấu hình đã gộp bằng
`uv run steam-rec show-config`. Trên máy 16 GB RAM, chỉ chạy `smoke` / fixture ở local; dữ liệu thật chạy trên Colab.

### Chạy full trên Colab (Spark + GPU)

Code được gửi lên VM dưới dạng snapshot, Bronze tải thẳng trên VM, mỗi phase checkpoint lên Drive.
[`scripts/colab/overnight.sh`](scripts/colab/overnight.sh) là state machine chạy tiếp được: phase nào đã xong thì bỏ qua.

```bash
scripts/colab/overnight.sh                                       # v3: Spark ELT + model Spark + model GPU, evaluate, report
VER=v4 scripts/colab/overnight.sh                                # v4: fit A/B, rescore, view warm/full/cold, hybrid, report
VER=v4 COLAB_GPU=cpu COLAB_HIGHMEM=1 PHASES="v4.legacy v4.report3 v4.serving" scripts/colab/overnight.sh
                                                                 # model Spark legacy (protocol B) + serving bundle 15 hệ
```

Quy tắc vận hành (hỏi trước khi tiêu CU, timeout, checkpoint, dừng VM) ở
[`docs/runbook-colab.md`](docs/runbook-colab.md). Kết quả trả về dưới dạng bundle chia nhỏ, kiểm tra SHA-256:

```bash
uv run steam-rec import --bundle-dir data/inbox/<run_id>     # kiểm tra SHA-256 từng part và từng file rồi import
python scripts/demo/publish_bundle.py <run_id>              # chủ dự án: phát hành bundle demo lên HF Hub
uv run python scripts/demo/verify_stream.py data/inbox/stream/<run_id>       # chủ dự án: kiểm tra top-20 v4.1, tính đáp án hit-rate
uv run --with huggingface_hub python scripts/demo/publish_stream.py data/inbox/stream/<run_id>
```

## Cấu trúc repo

```
src/steam_rec/
  ingestion/     snapshot Kaggle vào Bronze, bổ sung metadata game (HF, SteamSpy)
  pipelines/     silver, gold, modeling (v2, Spark), modeling_v3 (model GPU), eval_v4 (view, CI, hybrid),
                 eval_v4_legacy (Spark ALS / CB / popularity theo protocol B), serving_v41 (serving bundle), EDA, bộ chạy stage
  features/      global temporal split, k-core, tương tác CF
  models/        popularity, pop_recent, ALS, iALS, CB TF-IDF / embedding, EASE, SASRec, Two-Tower,
                 bộ chấm top-K dùng chung có mask lịch sử
  evaluation/    Recall / NDCG / coverage (Python + Spark), bootstrap, báo cáo benchmark
  serving/       ServingBundle / ServingDemo (pyarrow + numpy): top-20 của 15 hệ nạp lười, cold-start theo tag,
                 fallback, rule re-rank dùng chung cho web và đánh giá offline
  storage/       store S3 / local, đường dẫn lake, export bundle và import có kiểm tra
  common/        config (pydantic + YAML), Spark session, run_id, logging
configs/         base, môi trường (local / colab / cluster / demo), quy mô (smoke / dev / full), grid model
scripts/colab/   bootstrap, bộ chạy stage và orchestrator overnight.sh cho VM Colab
scripts/demo/    kiểm tra / phát hành / tải serving bundle (HF Hub), các script bundle cũ (deprecated)
streaming/       producer Kafka, job Spark Structured Streaming, kiểm tra đáp án, dashboard Streamlit, benchmark,
                 đánh giá re-rank offline
web/             adapter FastAPI (backend/) + giao diện Next.js 16 (frontend/)
infra/           Docker Compose theo profile: SILO, Spark standalone, Airflow (DAG pipeline), web; infra/stream: Kafka
tests/           unit (Spark local[2], lake giả) + integration (cần object store)
docs/ reports/   data contract, runbook, runlog, ghi chú nghiên cứu, báo cáo EDA và benchmark
```

## Kiểm thử và chất lượng code

```bash
uv run pytest                                              # unit test: split không rò rỉ, k-core, metric, mask, demo, eval v4
uv run --group web pytest tests/unit/test_web_backend.py   # API web trên lake giả
uv run pytest -m integration -o addopts=""                 # cần object store đang chạy (boto3 + s3a)
uv run ruff check src scripts tests web/backend streaming
cd web/frontend && npm run lint && npm run build
```

Test Spark của streaming chạy trong container (xem [`streaming/README.md`](streaming/README.md)).

## Nguyên tắc kỹ thuật

- **Tái lập được.** Version Kaggle được cố định, Bronze bất biến kèm manifest SHA-256, mọi output gắn `run_id`, và
  hash của config nằm trong `run_id`. Weight SASRec (protocol B) lưu trên Drive, SHA-256 ghi trong
  [`reports/v4/sasrec_B.json`](reports/v4/sasrec_B.json).
- **Idempotent và chạy tiếp được.** Stage có marker `_SUCCESS` sẽ được bỏ qua; huấn luyện dài được tách thành từng lần
  fit theo cấu hình, có thể chạy tiếp khi bị ngắt.
- **Truyền dữ liệu có kiểm tra.** Bundle được chia nhỏ; khi import, từng part và từng file đều được đối chiếu với manifest.
- **Đánh giá trung thực.** Chọn trên val, test chạy một lần, có khoảng tin cậy; biến thể thêm sau khi xem test được ghi rõ.
- **Không có secret trong git.** Thông tin đăng nhập nằm ở `~/.kaggle`, `.env` (đã gitignore) hoặc cache token của CLI.
- **Ưu tiên một máy.** Spark `local[*]` xử lý được 41M review. Chuyển sang cluster hay Apache Iceberg là thay đổi cấu hình
  và lớp lưu trữ (xem [`docs/research-iceberg.md`](docs/research-iceberg.md)), không phải viết lại.

## Lộ trình

- Chốt chu kỳ retrain CF và quyết định slot new-hot: A/B test phương án C, hoặc chạy offline "val rolling" (refit tới
  t_val, chấm ngay cửa sổ sau).
- Làm mới danh sách "game mới đang hot" hằng ngày từ streaming, thay vì đóng băng cùng top-20.
- Retrain định kỳ qua Airflow (refit trên toàn bộ dữ liệu để phục vụ), kèm monitoring hit-rate và drift theo tuần.
- Chấm điểm online từ embedding/factor đã export, để phục vụ mọi user thay vì chỉ user có top-K tính sẵn.
- Crawler tăng dần cho Steam Web API (`playtime_at_review`, dữ liệu 2023+, game mới) với namespace user riêng.
- Bảng Apache Iceberg (snapshot, time travel, schema evolution) thay cho thư mục `run=<id>`.

## Nguồn dữ liệu và miễn trừ

- Review, user và game lấy từ dataset Kaggle *Game Recommendations on Steam* (version 28).
- Mô tả, genres và categories của game lấy từ HF dataset `FronkonGames/steam-games-dataset` (MIT, cố định revision).
  Tag cho các game thiếu tag trong v28 lấy từ API SteamSpy.
- Bundle demo và dữ liệu streaming được phát hành tại HF dataset
  [`paingoat/steam-rec-demo`](https://huggingface.co/datasets/paingoat/steam-rec-demo).

Đây là đồ án môn Big Data, không liên kết và không được bảo trợ bởi Valve Corporation. Steam và logo Steam là nhãn hiệu
của Valve Corporation. Ảnh game trong web app được tải từ CDN công khai của Steam.
