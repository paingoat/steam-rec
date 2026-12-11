# Hợp đồng hạ tầng Docker (chung cho mọi nhánh)

> File này **giống hệt nhau** trên `main`, `feat/infra-update-v1` và `stream/kafka`. Muốn đổi thì đổi ở cả ba nhánh
> bằng cùng một commit (cherry-pick), để khi merge không bị conflict.

Mục tiêu: nhánh hạ tầng chính (SILO, Spark, Airflow, web) và nhánh streaming (Kafka) build **độc lập**, mỗi nhánh một
file compose, nhưng chạy chung một mạng Docker và gọi nhau bằng tên service cố định.

## 1. Network chung

- Tên: **`steam-rec-net`** (bridge). Là network **ngoài** (external): không compose nào tự tạo hay xoá nó.
- Tạo một lần: `scripts/infra/net.sh` (idempotent, tương đương `docker network create steam-rec-net`).
- Mọi file compose khai báo:

```yaml
networks:
  default:
    name: steam-rec-net
    external: true
```

## 2. Project và file compose

| Nhánh | File compose | `name:` (project) | Thư mục riêng của nhánh |
|---|---|---|---|
| hạ tầng chính | `infra/compose.yaml` | `steam-rec` | `infra/compose.yaml`, `infra/spark/`, `infra/airflow/`, `infra/web/`, `scripts/infra/` |
| streaming | `infra/stream/docker-compose.yml` | `steam-rec-stream` | `infra/stream/`, `streaming/` |

- Hai project khác tên, nên `docker compose up` của nhánh này không coi container của nhánh kia là "orphan".
- `container_name` luôn có tiền tố `steam-rec-` (ví dụ `steam-rec-kafka`).
- **Mỗi nhánh chỉ sửa file compose và thư mục của mình.**

## 3. Tên service và cổng

Trong network, gọi nhau bằng **tên service** (hostname). Cổng ra host luôn bind `127.0.0.1` (không mở ra ngoài máy).

| Service (hostname) | Nhánh | Cổng trong network | Cổng host | Ghi chú |
|---|---|---|---|---|
| `silo` | chính | 9000 (S3), 9001 (console) | 9000, 9001 | object store S3 (MinIO fork), bucket `steam-rec` |
| `spark-master` | chính | 7077, UI 8080 | 8080 | `spark://spark-master:7077` |
| `spark-worker-1`, `spark-worker-2` | chính | UI 8081 | 8081, 8082 | |
| driver Spark (trong `airflow`) | chính | UI 4040 | 4040 | |
| `airflow` | chính | 8080 | 8088 | api-server + scheduler (LocalExecutor) |
| `airflow-db` | chính | 5432 | — | Postgres metadata của Airflow |
| `web-backend` | chính | 8000 | 8000 | FastAPI |
| `web-frontend` | chính | 3000 | 3000 | Next.js |
| **`kafka`** | **streaming** | **9092** (listener `PLAINTEXT`, cho container) | **9094** (listener `EXTERNAL`, cho producer chạy trên host) | KRaft 1 node |
| **`kafka-ui`** | **streaming** | 8080 | **8090** | |
| **`stream-job`** | **streaming** | UI 4040 | **4041** | Spark UI của job streaming (4040 trên host là driver nhánh chính) |
| (dự trữ) `prometheus`, `grafana` | sau | 9090 / 3000 | 9090 / 3001 | chưa làm |

Quy ước cho streaming:

- Topic: `steam.reviews` (3 partition, key = `user_id`). Chi tiết message: `docs/streaming-kafka.md` mục 7.
- Kafka trong network: `kafka:9092`. Từ host: `127.0.0.1:9094`. Cấu hình listener mẫu cho image `apache/kafka`:

```yaml
KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:9094
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092,EXTERNAL://127.0.0.1:9094
KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT
```

- Spark Structured Streaming chạy `local[2]` (mặc định), hoặc gửi lên cluster chung `spark://spark-master:7077` khi
  profile `spark` của nhánh chính đang chạy. Lake chung (nếu cần) là SILO `http://silo:9000`.

## 4. Biến môi trường và secret

- Mỗi compose có file env riêng, **gitignored**, kèm `.env.example` được commit:
  - nhánh chính: `infra/.env`;
  - streaming: `infra/stream/.env`, biến có tiền tố `KAFKA_`.
- Không commit secret (mật khẩu, token).

## 5. Tài nguyên (máy local 16 GB, thường chỉ còn ~5 GB trống)

- Mọi service có `mem_limit` và `memswap_limit` bằng nhau, để container không lấn sang swap của máy. Heap JVM phải
  **nhỏ hơn** `mem_limit` (Kafka: `KAFKA_HEAP_OPTS=-Xmx512m -Xms512m` trong container khoảng 1g).
- `scripts/local/guard.sh` **không** giới hạn được container (Docker daemon chạy container ngoài cgroup của nó).
  Với container, `mem_limit` là lớp bảo vệ chính.
- Không bật mọi thứ cùng lúc ở local: Kafka + Spark + Airflow + web cộng lại vượt RAM trống.
