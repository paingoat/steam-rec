# Hạ tầng Docker: SILO, Spark standalone, Airflow, web

Một file compose (`infra/compose.yaml`, project `steam-rec`) chia theo **profile**. Tên service, cổng và network
dùng chung với nhánh streaming (Kafka) nằm ở [`docs/infra-contract.md`](infra-contract.md).

## Hai chế độ chạy pipeline

| Chế độ | Dùng khi | Spark | Lake | Điều phối |
|---|---|---|---|---|
| **`cluster`** (giống production) | Chạy pipeline Spark theo kiểu phân tán: 1 master, N worker | standalone `spark://spark-master:7077`, executor trên các worker | SILO, bucket riêng `steam-rec-cluster` (không đụng bucket `steam-rec` của env `local`), checkpoint `s3a://steam-rec-cluster/_spark/checkpoint` | Airflow DAG `steam_rec_pipeline` |
| **`colab`** | Train hoặc thử model GPU (EASE, SASRec, Two-Tower…), chạy full trên VM lớn | `local[*]` trên VM Colab | Drive (`/content/drive/...`) | `scripts/colab/overnight.sh`, `colab exec` |

- Ở laptop, `cluster` **chỉ chạy `--scale fixture`**: dữ liệu tổng hợp nhỏ, khoảng 2k user, 300 game và 40k review,
  sinh bằng `steam-rec fixture`. CLI chặn `--env cluster --scale dev|full`, trừ khi có
  `STEAM_REC_ALLOW_CLUSTER_HEAVY=1`. Biến này chỉ đặt trong `infra/.env.vps`.
- Dữ liệu thật (`dev`, `full`) chạy `cluster` trên một VPS: compose giữ nguyên, chỉ đổi file kích thước
  (xem mục "Lên VPS").
- `colab` không đổi gì so với trước (`configs/colab.yaml` giữ nguyên; test `test_existing_envs_unchanged`).
- Các stage GPU (v3: `export-inputs`, `refit`…) chỉ chạy trên Colab. DAG chỉ gồm các stage Spark:
  `silver → gold → train → evaluate → recommend`.

## Profile

| Profile | Service | `mem_limit` (`.env.local`) | UI (host) |
|---|---|---|---|
| (mặc định) | `silo`, `silo-init` (tạo 2 bucket rồi ngủ, khoảng 2 MB) | 512m + 32m | console 127.0.0.1:9001 |
| `spark` | `spark-master`, `spark-worker-1`, `spark-worker-2` (mỗi worker 1 core) | 320m + 2 × 1280m | master 127.0.0.1:8080, worker :8081 / :8082 |
| `airflow` | `airflow-db` (Postgres), `airflow` (api-server, scheduler, dag-processor, triggerer và driver Spark). Kéo theo cả `spark` | 192m + 2048m | Airflow 127.0.0.1:8088, driver :4040 |
| `web` | `web-backend` (FastAPI, đọc serving bundle `data/serving/v4.1`, re-rank qua Kafka `kafka:9092` nếu stack stream đang chạy), `web-frontend` (Next.js) | 2048m + 384m (đo 14/12 với history + hàng xóm EASE: khoảng 640 MiB + 180 MiB) | 127.0.0.1:3000, API :8000 |
| `client` | `spark-client`: driver một lần, chạy qua `scripts/infra/run.sh` | 1152m | driver 127.0.0.1:4041 |

Ba image tự build:

- `steam-rec/base`: Python 3.13, JRE 17, các thư viện đã khoá trong `uv.lock`, package `steam_rec`, và jar S3A
  đặt sẵn trong `pyspark/jars`. Master, worker và mọi driver chạy chung image này, vì `mapInPandas` cần driver và
  executor cùng Python, cùng thư viện.
- `steam-rec/airflow`: base + Airflow 3.4 trong venv riêng `/opt/airflow-venv`.
- `steam-rec/web-*`.

## Chạy ở local

```bash
scripts/infra/prefetch.sh                   # một lần: copy jar S3A và wheel pyspark từ cache máy vào infra/spark/
scripts/infra/up.sh --build spark           # SILO + master + 2 worker. Lần đầu tự tạo infra/.env và .env (không in secret)
#   http://127.0.0.1:8080  -> 2 worker ALIVE

# pipeline fixture trên cluster, bằng một driver tạm thời (ảnh Spark UI cho báo cáo)
scripts/infra/run.sh sh -c 'steam-rec fixture --out /tmp/fx && steam-rec ingest --env cluster --raw-dir /tmp/fx'
scripts/infra/run.sh steam-rec run all --env cluster --scale fixture --run-id fx-demo
#   http://127.0.0.1:4041 trong lúc chạy: tab Executors thấy 2 executor (spark-worker-1, spark-worker-2)

scripts/infra/up.sh --build airflow         # thêm Airflow (đã gồm SILO + Spark)
#   http://127.0.0.1:8088, đăng nhập admin / AIRFLOW_ADMIN_PASSWORD trong infra/.env
#   DAG steam_rec_pipeline -> Trigger (scale=fixture). Trigger lại với cùng run_id: các stage đã xong được bỏ qua

scripts/infra/down.sh                       # dừng hết. Giữ data/silo và volume Airflow
scripts/infra/up.sh --build web             # web demo riêng (cần data/serving/v4.1: fetch_serving.py, xem docs/web-demo.md)
```

### RAM: không bật mọi profile cùng lúc

- Laptop có 16 GB nhưng thường chỉ còn khoảng 5 GB trống. Bật cả bốn profile cần khoảng 7,1 GB `mem_limit`, nên
  `up.sh` từ chối.
- Tổ hợp gợi ý:
  - `spark`: chụp UI và chạy pipeline fixture, khoảng 3,4 GB (+1,1 GB khi có driver `run.sh`);
  - `airflow` (gồm cả spark): chạy DAG, khoảng 5,7 GB. Cần đóng bớt ứng dụng nếu RAM trống ít hơn;
  - `web`: chạy riêng, khoảng 3 GB (gồm SILO).
- **`mem_limit` là lớp bảo vệ chính.** Mọi service có `mem_limit = memswap_limit` (container không lấn sang swap
  của máy). `scripts/local/guard.sh` **không** giới hạn được container, vì Docker daemon chạy chúng ngoài cgroup
  của nó. `guard.sh` chỉ dùng cho tiến trình chạy trên host (pytest…).
- **`up.sh`** cộng `mem_limit` của các service sắp bật (bỏ qua container đang chạy), thêm 256 MiB dự phòng (`mem_limit` vốn đã là cận trên), rồi so
  với `MemAvailable`. Thiếu thì từ chối và in bảng RAM từng service.
- **Heap JVM nhỏ hơn `mem_limit`**, chừa chỗ cho off-heap, metaspace và Python worker:

  | Container | Limit | Gồm |
  |---|---|---|
  | worker | 1280m | daemon 128m + executor 512m (Spark yêu cầu tối thiểu 450m; + off-heap khoảng 250m) + Python worker khoảng 192m (không dùng `spark.executor.pyspark.memory`: Spark áp nó thành RLIMIT_AS, giới hạn bộ nhớ ảo, nên `import pandas` lỗi `MemoryError`) |
  | master | 320m | daemon 128m |
  | airflow | 2048m | các thành phần Airflow (khoảng 1 GB) + driver (JVM 512m + Python, khoảng 0,95 GB) |

  Đo thật trên fixture (2026-12-08, `docker stats`, đỉnh), lần chạy từ đầu `fx-demo2` mất khoảng 2 phút và không
  có OOM:

  | Container | Đỉnh | Limit |
  |---|---|---|
  | `spark-worker-1/2` | 1138 MiB | 1280m. Bản 1024m đầu tiên bị OOM-kill một lần; Spark tự chạy lại task |
  | `spark-client` (driver) | 951 MiB | 1152m |
  | `spark-master` | 220 MiB | 320m |
  | `silo` | 322 MiB | 512m |
  | `web-backend` | v4.1: 823 MiB (top-20 v4.1 của 100k user + catalog 46k game; top-K v2 chỉ nạp khi cần). Bản v2 cũ: 1737 MiB, ổn định 1,52 GiB | 2048m. Bản 768m bị OOM-kill lúc khởi động (v2) |
  | `web-frontend` | 83 MiB | 384m |

  Test `tests/unit/test_infra_sizes.py` kiểm tra các ràng buộc này cho cả `.env.local` lẫn `.env.vps`.

## Cấu hình và secret

| File | Nội dung | Git |
|---|---|---|
| `infra/.env.local` | Chỉ kích thước (mem_limit, heap, core) cho laptop | commit |
| `infra/.env.vps` | Kích thước cho VPS (ví dụ 8 vCPU / 32 GB), `STEAM_REC_ALLOW_CLUSTER_HEAVY=1` | commit |
| `infra/.env` | Secret: tài khoản SILO, mật khẩu Postgres và admin Airflow, JWT secret | **gitignored**, `up.sh` tự sinh |
| `.env` (gốc repo) | `S3_*` cho lệnh `uv run steam-rec ...` chạy trên host | **gitignored** |
| `configs/cluster.yaml` | env `cluster`: master `spark://spark-master:7077`, checkpoint `s3a://`, `local_dir` trong container | commit |

- Kích thước trong `.env.*` đi vào container qua biến `STEAM_REC_EXECUTOR_MEMORY`, `STEAM_REC_DRIVER_MEMORY`…
  Các biến này ghi đè giá trị trong `configs/cluster.yaml`.
- `SPARK_DRIVER_HOST` (tên container) để executor gọi ngược về driver.

## Lên VPS

1. Cài Docker, clone repo, rồi chạy `scripts/infra/prefetch.sh`. Không có cache thì script tải jar từ Maven
   Central.
2. Sửa `infra/.env.vps` theo máy thật (giữ heap < limit; test kích thước sẽ báo nếu sai).
3. `scripts/infra/up.sh --env-file infra/.env.vps --build airflow`.
4. Nạp dữ liệu thật vào Bronze: `scripts/infra/run.sh --env-file infra/.env.vps steam-rec ingest --env cluster`
   (cần Kaggle credentials trong container; chưa làm).
5. Trigger DAG với `scale=full`, `ingest_fixture=false`.
6. Cổng đang bind `127.0.0.1`: truy cập UI qua SSH tunnel (`ssh -L 8088:127.0.0.1:8088 ...`), không mở ra Internet.

## Ghi chú kỹ thuật

- Driver chạy client mode trong container `airflow` (hoặc `spark-client`). Executor chạy trên worker. Shuffle và
  scratch ghi vào `/tmp/spark-local` của từng container.
- Checkpoint RDD (ALS) phải nằm ở nơi mọi node đều thấy, nên dùng `s3a://`.
- Không cần `spark.jars.packages`: jar `hadoop-aws` 3.4.1 và AWS SDK bundle đã có trong image
  (`STEAM_REC_S3A_JARS_IN_IMAGE=1`), nên không tải ivy lúc chạy và executor có cùng jar.
- Airflow nằm trong venv riêng, cài theo constraints chính thức. Pipeline giữ venv đã khoá của nó, nên hai bên
  không xung đột phiên bản.
- `web-frontend` dùng chung network namespace với `web-backend` (`network_mode: service:web-backend`).
  `NEXT_PUBLIC_API_URL=http://localhost:8000` được dùng ở cả trình duyệt lẫn lúc render phía server (SSR). Nếu tách
  container, SSR gọi `localhost:8000` sẽ trỏ vào chính container frontend và bị `ECONNREFUSED`. Cách này không phải
  sửa code `web/`. Cổng 3000 vì vậy được publish trên service `web-backend`.
- Không cần pool: DAG đặt `max_active_runs=1` và `max_active_tasks=1`, nên mỗi lúc chỉ có một driver.

## Tự chạy để xem (cho báo cáo)

Bốn bài, mỗi bài khoảng 5 phút. Chạy **lần lượt**, xong bài nào thì `scripts/infra/down.sh` rồi mới sang bài
sau. Image đã build sẵn trên máy; bỏ `--build` nếu không sửa code.

**1. Cụm Spark phân tán (ảnh: "xử lý phân tán")**

```bash
scripts/infra/up.sh spark
```

Mở http://127.0.0.1:8080 (Spark Master). Thấy 2 worker `ALIVE`, mỗi worker 1 core và 512 MiB. Đây là cụm
standalone gồm 1 master và 2 worker; mỗi worker là một container riêng.

**2. Pipeline chạy trên cụm (ảnh: executor, task chia cho 2 máy)**

```bash
scripts/infra/run.sh steam-rec run all --env cluster --scale fixture --run-id xem-thu-1
```

- Trong lúc chạy (khoảng 2 phút), mở http://127.0.0.1:4041:
  - tab **Executors**: 2 executor ở `spark-worker-1` và `spark-worker-2`, cột *Total Tasks* chia gần đều;
  - tab **Jobs / Stages**: các bước silver → gold → ALS…, xem DAG của từng job.
- Trang :8080 hiện app đang chạy trong *Running Applications*.
- Dữ liệu là fixture tổng hợp đã nạp sẵn trong bucket `steam-rec-cluster`. Nếu bucket trống, chạy trước:
  `scripts/infra/run.sh sh -c 'steam-rec fixture --out /tmp/fx && steam-rec ingest --env cluster --raw-dir /tmp/fx'`.

**3. Airflow điều phối (ảnh: Graph/Grid của DAG)**

```bash
scripts/infra/down.sh && scripts/infra/up.sh airflow      # cần khoảng 5,7 GB RAM trống
grep AIRFLOW_ADMIN_PASSWORD infra/.env                     # mật khẩu đăng nhập (đừng dán vào báo cáo)
```

- Mở http://127.0.0.1:8088, đăng nhập `admin`.
- DAG `steam_rec_pipeline` → **Trigger** (scale `fixture`, `run_id` để trống). Tab **Graph** thấy chuỗi
  `ingest → silver → gold → train → evaluate → recommend` xanh dần, mất khoảng 3 phút. Trong lúc chạy:
  - http://127.0.0.1:4040 là Spark UI của task đang chạy;
  - :8080 thấy app.
- Trigger lại với đúng `run_id` vừa tạo (xem trong tab Grid) và bỏ tick `ingest_fixture`: mỗi task xong trong
  khoảng 1 giây. Pipeline idempotent theo `run_id`, stage nào đã xong thì bỏ qua.

**4. Lake trên SILO và web demo**

- http://127.0.0.1:9001 (console SILO, tài khoản trong `infra/.env`). Có 2 bucket:
  - `steam-rec`: lake của env `local`;
  - `steam-rec-cluster`: lake của cluster.
  Trong `steam-rec-cluster` thấy `bronze/`, `silver/`, `gold/`, `artifacts/<run_id>/` (model, `metrics/test.json`)
  và `_spark/checkpoint`.
- `scripts/infra/down.sh && scripts/infra/up.sh web`, rồi mở http://127.0.0.1:3000 (web demo). API ở
  http://127.0.0.1:8000/docs.

Xem RAM thật từng container trong lúc chạy: `docker stats`.
