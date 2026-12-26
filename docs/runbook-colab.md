# Runbook — Colab CLI

Cách nhóm chạy pipeline đầy đủ bằng [google-colab-cli](https://github.com/googlecolab/google-colab-cli). Job chạy foreground trong kernel và
luôn đặt `--timeout`, vì VM bị thu hồi khi kernel rảnh; mỗi phase lưu kết quả lên Drive để chạy tiếp được.
Drive: `/content/drive/MyDrive/Research/steam-rec/<run_id>/`.
👤 = bước người dùng phải tự làm.

> **Nhiều tài khoản:** mọi lệnh `colab …` dưới đây chạy qua wrapper `colab-as <profile> …`
> (ví dụ `colab-as quan sessions`). `colab-as` là wrapper riêng của nhóm, mỗi profile là một tài
> khoản Colab. Giữ nguyên profile cho cả vòng đời session. Chỉ có một tài khoản thì dùng thẳng `colab`.

| Run | Session | Profile | Máy | Cách chạy | Kết quả |
|---|---|---|---|---|---|
| v1 | `steam-rec-mvp` | — | CPU high-mem | từng stage (mục 1–5) | — |
| v2 (2026-11-25) | `steam-rec-v2` | `khai` | CPU high-mem | từng stage (mục 1–5) | `reports/benchmark_notes.md` |
| v3 (2026-12-07/08) | `steam-rec-v3` | `quan` | A100 | `scripts/colab/overnight.sh` (mục 6) | `reports/benchmark_v3.md` |
| v4 / v4.1 (2026-12-08/11) | `steam-rec-v4` | `quan` | A100; CPU cho `v4.stream` | `VER=v4 scripts/colab/overnight.sh` | `reports/benchmark_v4.md` |
| bundle + history, hàng xóm EASE (2026-12-14 tối) | `steam-rec-v4` | `quan` | CPU high-mem, 0,17 CU | `PHASES=v4.serving` (EASE nghịch đảo trên CPU 13 phút, RAM đỉnh 40 GB) | `docs/data-contracts.md` (mục serving bundle) |
| serving bundle v4.1 (2026-12-14) | `steam-rec-v4` | `quan` | CPU high-mem, 0,3 CU | `PHASES="v4.dry3 v4.legacy v4.report3 v4.serving"` | `docs/data-contracts.md` (mục serving bundle) |

Các lệnh ở mục 1–5 dùng biến `S` cho tên session, ví dụ `S=steam-rec-v3`.

## 0. Kiểm tra (read-only, không tốn CU)
```bash
colab whoami && colab sessions && colab usage
```
Nếu gặp 401/403 hoặc token hết hạn: 👤 chạy lại `colab sessions` trong terminal riêng và dán mã đăng nhập.
`colab auth` **không** sửa được lỗi này.

## 1. Tạo VM và mount Drive
```bash
colab new -s $S --high-mem          # CPU high-RAM (đã duyệt: gói Pro)
```
👤 `colab drivemount -s $S` (cần thao tác consent trong trình duyệt).

## 2. Đồng bộ code (snapshot theo commit, không cần GitHub/PAT)
```bash
git archive --format=tar.gz HEAD > src.tgz   # chỉ đóng gói code đã commit
git rev-parse HEAD > src.sha
colab upload -s $S src.tgz /content/src.tgz
colab upload -s $S src.sha /content/src.sha
uv run python -c "...get bronze _manifest.json..." > bronze_manifest_local.json   # vài KB
colab upload -s $S bronze_manifest_local.json /content/bronze_manifest_local.json
colab exec -s $S --timeout 900 -f scripts/colab/bootstrap.py
```
Kernel giữ module đã import giữa các lần `exec`. **Sau khi upload code mới**, chạy
`colab restart-kernel -s $S` rồi bootstrap lại.

## 3. Ingest trên VM và đối chiếu Bronze local
```bash
colab exec -s $S --timeout 1800 --env STAGES=ingest --env SCALE=full -f scripts/colab/run_stage.py
```
kagglehub thử tải ẩn danh trước. Nếu bị chặn, truyền `--env KAGGLE_USERNAME=... --env KAGGLE_KEY=...`
(giá trị có thể nằm lại trong `~/.config/colab-cli/history`, file có quyền 0600).
Nếu SHA-256 khác Bronze local thì stage dừng.

## 4. Pipeline: mỗi lần `exec` là một hoặc vài stage, chạy foreground
```bash
RID=<YYYYMMDDTHHMMSSZ-sha-cfg>   # cố định cho cả lần chạy
colab exec -s $S --timeout 5400 --env STAGES=silver,gold --env SCALE=full --env RUN_ID=$RID -f scripts/colab/run_stage.py
colab exec -s $S --timeout 5400 --env STAGES=train      --env SCALE=full --env RUN_ID=$RID -f scripts/colab/run_stage.py
colab exec -s $S --timeout 3600 --env STAGES=evaluate,recommend,export --env SCALE=full --env RUN_ID=$RID -f scripts/colab/run_stage.py
```
- Job trên VM chạy foreground trong kernel. **Không dùng `nohup` hay `&` trên VM.**
- Sau mỗi stage: lake (silver, gold, artifacts của `RID`) được mirror lên Drive.
  Stage đã xong có marker `artifacts/<RID>/stages/<stage>.json`, chạy lại sẽ tự bỏ qua.
- Theo dõi: stdout, `colab status -s $S`, `colab log -s $S -n 20`.

## 5. Lấy kết quả về và dừng VM
```bash
colab ls -s $S /content/export/$RID
for f in ...parts...; do colab download -s $S /content/export/$RID/$f data/inbox/$RID/$f; done
uv run steam-rec import --bundle-dir data/inbox/$RID      # verify SHA-256 + import vào SILO
colab stop -s $S && colab sessions             # bắt buộc, kể cả khi lỗi
```
Model Spark ALS đầy đủ (user factors, cỡ GB) chỉ nằm trên Drive. Bundle chỉ chứa phần dùng cho serving:
top-K, metrics, item factors, CB kNN, catalog.

## 6. Chạy v3 / v4 bằng `scripts/colab/overnight.sh`

Từ v3, các bước trên được gói trong một state machine chạy tiếp được: mỗi phase xong thì đánh dấu ở
`.local/<ver>/done/<phase>`, trial/stage đã xong trên VM cũng được bỏ qua (marker + checkpoint Drive). Script tự tạo VM,
gửi snapshot code, bootstrap, chạy từng phase foreground với timeout, theo dõi CU và dừng VM khi xong.

Cấu hình ở `.colab.conf`: `COLAB_PROFILE=quan`, `COLAB_SESS=steam-rec-v3`, `COLAB_GPU=A100`, `CU_CAP=100`. Với
`VER=v4`, session là `steam-rec-v4` và trần là `V4_CU_CAP` (mặc định 40). Lake v4 dùng lại run v3
(`20261207T160150Z-1aed5df-v3full`), khôi phục Silver/Gold/model từ Drive.

```bash
scripts/colab/overnight.sh                                       # v3: chạy mọi phase còn lại
PHASES="train gpu.ease" scripts/colab/overnight.sh               # chỉ chạy các phase này
VER=v4 scripts/colab/overnight.sh                                # v4: fit A/B, rescore, view warm/full/cold, hybrid, report
VER=v4 PHASES=v4.stream COLAB_GPU=cpu scripts/colab/overnight.sh # (cũ) top-20 của 5 hệ v4.1 cho Kafka
VER=v4 COLAB_GPU=cpu COLAB_HIGHMEM=1 V4_CU_CAP=2 PHASES="v4.dry3 v4.legacy v4.report3 v4.serving" scripts/colab/overnight.sh
                                                                 # model Spark legacy theo protocol B + serving bundle 14 hệ
```

| Exit code | Ý nghĩa | Làm gì |
|---|---|---|
| 0 | xong hết, VM đã dừng | lấy kết quả (report, bundle) |
| 3 | `NEED_DRIVE_AUTH` | 👤 mở URL trong `.local/HANDOFF.md`, rồi `scripts/colab/drivemount.sh enter`, chạy lại |
| 4 | `NEED_FIX`: một phase lỗi | đọc log trong `.local/logs/`, sửa, chạy lại |
| 5 | không có VM (A100 hết máy, 503) | chạy lại sau |
| 6 | vượt trần CU | VM đã dừng; cân nhắc trước khi nâng trần |

Sau `v4.serving`: `scripts/demo/verify_serving.py data/inbox/serving/<run>-v41 --expect <manifest cũ>` →
`publish_serving.py` (HF `serving/v4.1/`) → `fetch_serving.py` để kiểm tra lại. Lưu ý:
- Kernel giữ `os.environ` giữa các lần `exec`: phase nào đọc `MODELS`/`FORCE_STAGES` phải truyền rõ (kể cả giá trị rỗng),
  nếu không giá trị của phase trước sẽ dùng lại (14/12: `v4.legacy` bỏ qua ALS vì `MODELS` của `v4.dry3`).
- `colab download` một file `.md` có thể trả về notebook JSON; `download_v4_report` tự chuyển lại bằng
  `scripts/colab/md_from_download.py`.

(Cũ) sau `v4.stream`: kiểm tra top-20 bằng `scripts/demo/verify_stream.py` (xem `docs/streaming-kafka.md`).

## Recovery
| Triệu chứng | Cách xử lý |
|---|---|
| `Session not found` / 404 / VM bị thu hồi | `colab sessions` → `colab new` → 👤 drivemount → bootstrap → chạy lại `run_stage` với **cùng `RUN_ID`**. Lake được khôi phục từ Drive, stage đã xong sẽ bị bỏ qua |
| Kernel treo | `colab restart-kernel -s $S`, bootstrap, chạy lại stage |
| `Drive not mounted` | 👤 `colab drivemount -s $S` |
| OOM Spark | giảm `STEAM_REC_DRIVER_MEMORY`/tăng `STEAM_REC_SHUFFLE_PARTITIONS` qua `--env`, hoặc thu nhỏ grid ALS |
