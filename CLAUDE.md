# Steam Recommendation — hướng dẫn cho Claude Code

Dự án chỉ dùng **Claude Code**: hướng dẫn cho agent nằm duy nhất ở file này và `.claude/` (skills). Không thêm
`AGENTS.md`, `.codex/`, `.agents/` hay file hướng dẫn cho agent khác (đã gitignore). Ngoại lệ: `web/frontend/AGENTS.md`
do `next dev` tự sinh (khối `nextjs-agent-rules`), giữ trong git để cây sạch; đừng sửa tay.

Bối cảnh dự án: xem `.claude/context/` (gitignored) (propose, plan). Local Ubuntu là source of truth cho code,
dữ liệu cuối cùng, cấu hình và demo; Google Colab chỉ là compute tạm thời.

## Máy local (đo 2026-12-07)

- Laptop ASUS TUF Gaming A15 (FA507NU), Ubuntu 26.04, CPU AMD Ryzen 7 7735HS (8 nhân / 16 luồng),
  **RAM 16 GB (dùng được ~14 GiB) + swap 4 GB**, SSD còn trống ~180 GB.
- GPU: iGPU Radeon 680M + **dGPU NVIDIA RTX 4050 Laptop (6 GB VRAM)**, driver `nvidia-driver-595-open`.
  dGPU thường bị **tắt (chế độ Eco, `dgpu_disable=1`)** nên `nvidia-smi` báo lỗi và `lspci` không thấy card; muốn dùng CUDA
  thì người dùng phải tự bật dGPU (đổi chế độ GPU, có thể cần reboot). Agent không tự đổi chế độ GPU.
  Kiểm tra: `cat /sys/devices/platform/asus-nb-wmi/dgpu_disable` (0 = bật) rồi `nvidia-smi`.
- Khi dGPU bật, 4050 chỉ hợp cho việc GPU nhỏ (embed text ~30k game, thử nhanh model torch trên mẫu). Train full
  (EASE trên 30k item, SASRec trên 3M user) vẫn chạy trên Colab A100, vì 6 GB VRAM và 16 GB RAM không đủ.
- Công cụ: Java 17, `uv` (project dùng Python 3.13 qua uv; Python hệ thống là 3.14), Docker, `colab` CLI.
  Mạng hiện là **WiFi** (trước đây 4G; xem mục Colab). NetworkManager bật WiFi power-save theo mặc định.
- **Không chạy Spark trên dữ liệu thật ở local**, kể cả scale smoke (silver vẫn quét `recommendations.csv` 2 GB).
  Máy đã từng treo khi chạy EDA Spark full song song với pytest. Không chạy hai tiến trình nặng cùng lúc.
- Lệnh local có thể nặng chạy qua `scripts/local/guard.sh <test|docker|colab|light> -- <lệnh>` (cgroup giới hạn
  RAM/CPU, từ chối khi RAM trống < 2.5 GB). `steam-rec run --env local --scale dev|full` bị chặn trong CLI.
- Local chỉ dùng cho: code, ruff, unit test trên fixture nhỏ (Spark `local[2]`), job chỉ cần mạng, demo/web với bundle nhỏ.
  EDA và pipeline smoke/dev/full chạy trên Colab CPU `--high-mem`; train GPU (torch) chạy trên Colab GPU.

## Hạ tầng Docker (compose) — đọc `docs/infra.md` trước khi làm

- Một compose `infra/compose.yaml` (project `steam-rec`), chia profile: mặc định SILO, `spark` (master + 2 worker),
  `airflow` (kèm spark), `web`, `client` (driver tạm thời). Tên service, cổng, network ngoài `steam-rec-net`: theo
  `docs/infra-contract.md` (hợp đồng chung với compose streaming `infra/stream/`; đổi thì sửa cùng commit với compose).
- Luôn bật bằng `scripts/infra/up.sh [--env-file infra/.env.local|.env.vps] <profile...>`: script tự tính tổng
  `mem_limit` so với RAM trống. **Không bật mọi profile cùng lúc ở local** (khoảng 7 GB; riêng `airflow` gồm spark khoảng 5,7 GB).
- `guard.sh` **không** giới hạn được container. Với container, `mem_limit = memswap_limit` trong compose là lớp bảo
  vệ chính; heap JVM phải nhỏ hơn limit (`tests/unit/test_infra_sizes.py`).
- Kích thước chỉ đổi trong `infra/.env.local` / `infra/.env.vps`. Secret ở `infra/.env` (gitignored, `up.sh` tự
  sinh): không đọc, không in ra.
- Env `cluster` ở local chỉ chạy `--scale fixture`. Env `colab` giữ nguyên, dùng cho train/model GPU.

## Web demo (tạm thời) — đọc `docs/web-demo.md` trước khi làm

- Thiết kế chính là pipeline batch trong `src/steam_rec/`. Phần web là lớp vỏ quanh `steam_rec.serving`
  (`ServingDemo` / `open_demo`): code web đặt trong `web/`. Người làm web **không sửa `src/steam_rec/`** hay config
  pipeline; loader `src/steam_rec/serving/` và stage export `v4-serving` do chủ dự án đổi cùng bundle. Cần API mới thì
  viết adapter trong `web/`, hoặc đề xuất cho chủ dự án.
- Dữ liệu không nằm trong git: **serving bundle v4.1** trên HF dataset public `paingoat/steam-rec-demo`
  (`serving/v4.1/`, không cần token, verify SHA-256):
  `uv run --with huggingface_hub python scripts/demo/fetch_serving.py` → `data/serving/v4.1/` (+ `data/replay/` cho Kafka).
  Bundle có 14 hệ (manifest: nhãn, nhóm, ndcg protocol B, hit-rate tham chiếu), mặc định `h1` = **Fusion** (SASRec + 0.25·EASE; tên cũ H1, ID giữ `h1`);
  top-K từng hệ nạp lười (LRU). Web lấy danh sách model từ `GET /api/models`: **thêm model = export bundle + manifest,
  không sửa web**. Bundle v2 (`fetch_bundle.py`) và `fetch_stream.py` đã deprecated.
- Bundle còn có `history.parquet` (review trước 01/11/2022, có giờ chơi) và `item_neighbors.parquet` (top-50 hàng xóm
  EASE protocol B): nguồn của hàng "Because You Played X" (`/api/because`) và trang lịch sử `/history`.
- Re-ranking theo rule (không phải inference): event "I just played this" → topic Kafka `steam.web.events` →
  `web/backend/rerank.py` (bật bằng `STEAM_REC_KAFKA`; không có Kafka thì giữ event trong bộ nhớ).
- Người làm web không cần Colab: các quy tắc Colab bên dưới chỉ áp dụng cho pipeline.

## Streaming (Kafka) — đọc `docs/streaming-kafka.md` trước khi làm

- Code streaming đặt trong `streaming/` (docker-compose trong `infra/stream/`); hiển thị web thì thêm adapter trong `web/`.
- Docker: theo `docs/infra-contract.md` (network ngoài `steam-rec-net`, project `steam-rec-stream`, service `kafka`/`kafka-ui`,
  cổng cố định). Chỉ sửa `infra/stream/`; compose của phần chính là `infra/compose.yaml`, không đụng tới.
- **Không sửa `src/steam_rec/`, `configs/`, `scripts/colab/`, `scripts/demo/`**; thư viện mới vào dependency group
  `stream` của `pyproject.toml`.
- Dữ liệu: `uv run --with huggingface_hub python scripts/demo/fetch_serving.py` → `data/serving/v4.1/` (top-20 của 14
  hệ, mỗi hệ một file trong `topk/`, catalog, manifest có `reference_hit_rate`) và `data/replay/replay_test.parquet`.
  Không cần Colab/MinIO/Drive/token. `stream_job` đọc thư mục `topk/` (`--models` để chọn hệ).
- **Không** dùng top-K của bundle v2 cũ (`data/lake/artifacts/<run>/topk`) cho hit-rate (che cả review giai đoạn test
  nên luôn bằng 0). `data/serving/v4.1/topk/` thì đúng (chỉ mask lịch sử trước 01/11/2022).
- Tiêu chí đúng: phát lại hết replay thì hit-rate mỗi hệ khớp `data/serving/v4.1/manifest.json["reference_hit_rate"]`
  (14 hệ, E2E exact match ngày 14/12: Fusion 0.1692, SASRec 0.1638, EASE 0.1269, pop_recent_ext
  0.1165, ALS Spark 0.1040, ... bảng đủ ở `docs/streaming-kafka.md` mục 4).
- Top-K do stage `v4-serving` xuất (`VER=v4 PHASES=v4.serving COLAB_GPU=cpu COLAB_HIGHMEM=1 scripts/colab/overnight.sh`),
  rồi `scripts/demo/verify_serving.py` → `publish_serving.py`. Topic `steam.web.events` chỉ dành cho web (re-rank),
  không đưa vào hit-rate.

## Google Colab CLI

- CLI: `colab` (PyPI `google-colab-cli`, cài bằng `uv tool install google-colab-cli`; nâng cấp `uv tool upgrade google-colab-cli`).
  Nguồn: https://github.com/googlecolab/google-colab-cli
- Skill: `.claude/skills/colab-operator/SKILL.md` — bản chính thức, lấy từ `colab skill` của CLI v0.7.5
  (khớp với bản đã cài). Không sửa file này; quy tắc riêng của dự án ghi ở đây. Khi nâng cấp CLI,
  cập nhật bằng `colab skill > .claude/skills/colab-operator/SKILL.md`.
- Auth: ở v0.7.5 mặc định là `--auth=oauth2` (README/skill nói `adc`, nhưng `colab --help` của bản cài là `oauth2`).
  Token được cache tại `~/.config/colab-cli/token.json`, nằm ngoài repo. Kiểm tra bằng `colab whoami` / `colab sessions`.
  Lần đăng nhập đầu là flow copy-paste mã trong trình duyệt, nên người dùng phải tự làm; agent không chạy được.
- **Nhiều tài khoản:** máy có nhiều tài khoản Colab; chạy CLI qua wrapper `colab-as <profile> <lệnh>` (mỗi profile một HOME
  riêng, `colab-as ls`, `colab-as all usage`). **Hỏi người dùng dùng tài khoản nào** trước khi tạo VM/tiêu CU; dùng cùng
  một profile cho cả vòng đời session (`new`/`exec`/`stop`). v2 (2026-11-25): profile `khai`, session `steam-rec-v2`;
  v3/v4: profile `quan`, session `steam-rec-v3` / `steam-rec-v4` (`.colab.conf`, xem `docs/runbook-colab.md`).
- **Mạng local (WiFi, trước đây 4G) có hạn:** tránh kéo file nặng về local; **hỏi trước khi tải về bất kỳ file/tập > 100 MB** (Colab download,
  HF, dataset…). Ưu tiên xử lý dữ liệu lớn trên VM và chỉ mang về output gọn.
- Không bao giờ lưu credentials vào repo: không có token, `kaggle.json`, `.env`, service-account JSON, và không nhúng PAT
  vào notebook/script. `colab auth` và `colab drivemount` là thao tác tương tác, nên **để người dùng tự chạy**.

### Quy tắc vận hành (bắt buộc)

1. **Hỏi trước khi tiêu Compute Units.** Phải có đồng ý của người dùng trước khi: tạo VM GPU/TPU, dùng `--high-mem`,
   chạy full pipeline/training, hoặc job dài hơn vài phút. Các lệnh read-only (`sessions`, `status`, `usage`, `ls`, `log`,
   `whoami`, `version`) thì được chạy tự do.
2. **Ưu tiên CPU cho ETL Spark.** Spark `local[*]` trên VM CPU (thêm `--high-mem` khi cần RAM và đã được đồng ý).
   Chỉ dùng GPU khi workload thực sự dùng được GPU (ví dụ embedding/neural model); Spark MLlib ALS/TF-IDF không cần GPU.
   Khi đã cần GPU thì bắt đầu từ `T4`.
3. **Chạy foreground, không chạy detached.** Không dùng `nohup ... &`, `subprocess.Popen` tách rời, `tmux`/`screen`
   để chạy batch job trên VM. Khi kernel idle, VM bị thu hồi (đã từng mất kết quả trong vòng 30 phút).
   Dùng: `colab exec -s NAME --timeout 5400 -f script.py`, hoặc `colab run --timeout ... script.py` cho job ephemeral.
4. **Luôn đặt `--timeout`.** Mặc định của `colab exec`/`colab run` chỉ là **30 giây**. Đặt timeout theo thời gian ước tính
   cộng thêm biên an toàn (smoke: 120–300 s; ETL: 1800–5400 s). Job dài hơn ~90 phút thì chia thành các phase có
   checkpoint, mỗi phase một lệnh `exec`. Với Bash tool local, đặt `timeout`/`run_in_background` phù hợp để lệnh
   `colab exec` không bị cắt giữa chừng.
5. **Tránh truyền dữ liệu.** Dataset Kaggle tải thẳng trên VM (hoặc đọc từ Drive), không upload từ local.
   Chỉ trả về những gì cần: lọc cột/trường thừa trước khi đóng gói (ví dụ: bỏ hidden states `h` khi chỉ cần
   `ids/order/ll` đã giảm bundle từ 470 MB còn 11 MB). Ưu tiên Parquet nén, top-K, metrics, manifest
   thay vì intermediate thô.
6. **Upload file lớn theo chunk.** Một lần upload ~500 MB qua `colab upload` từng lỗi HTTP 500.
   Với file > ~100 MB: ưu tiên dữ liệu đã nằm trên Drive; nếu bắt buộc upload thì `split -b 45M`, upload từng phần
   (~3 phút/phần), ghép lại trên VM và kiểm tra SHA-256.
7. **Checkpoint/artifacts lên persistent storage.** `/content` sẽ mất khi VM dừng. Mỗi phase ghi output + manifest (SHA-256,
   run_id, git commit, config hash) lên Drive (ví dụ `/content/drive/MyDrive/Research/steam-rec/<run_id>/...`) hoặc
   `colab download` về local ngay sau phase. Job phải resume được từ checkpoint, không chạy lại từ đầu.
8. **Quản lý session và dừng VM.** Luôn dùng `-s <tên>` rõ ràng. Trước khi tạo VM mới, kiểm tra `colab sessions`,
   không tạo trùng. Sau khi xong (kể cả khi lỗi), lấy artifacts rồi `colab stop -s <tên>` và xác nhận lại bằng
   `colab sessions`. Ưu tiên `colab run` (tự teardown) cho job một lần.
9. **Báo cáo trung thực.** Nếu lệnh lỗi, timeout hoặc session bị prune thì báo đúng như vậy, kèm `colab log -s NAME -n 20`.
   Không suy đoán là job đã thành công.
10. **Kinh nghiệm từ run full 2026-11-11:**
    - Từ Bash tool, `colab exec` **phải có `< /dev/null`**. Nếu không, client chờ stdin và treo vô hạn, job không bao giờ
      đến kernel.
    - Sau `colab restart-kernel`, hoặc khi session Claude Code kết thúc, phải dừng mọi client `colab exec` cũ ở local
      (TaskStop hoặc `kill <PID>`, **không dùng `pkill -f`** vì nó kill luôn shell hiện tại). Client mồ côi có thể ghi đè log.
    - ALS full (17M tương tác, 3.3M user) trên VM 8 nhân mất khoảng 22 phút mỗi lần fit, kể cả ở rank 32.
      Mỗi lần `exec` chỉ fit một cấu hình (`STEAM_REC_MAX_ALS_FITS=1`, stage train resume được).
