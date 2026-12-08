# Runlog v3 — thêm model GPU (EASE, iALS, SASRec, Two-Tower, CB-emb, Popularity gần đây)

Nhật ký tiến độ để bàn giao khi có sự cố. Mới nhất ở cuối. Kế hoạch: train → chọn trên val → refit (train+val)
→ test một lần, giữ chuẩn đánh giá v2 (split thời gian chung, 100k user, cùng mask).

**Cách tiếp tục khi bị gián đoạn:** đọc mục mới nhất bên dưới, kiểm tra `.local/v3_state.json` (máy chạy
orchestrator), rồi chạy lại `scripts/colab/overnight.sh` — nó tiếp từ phase dở, các trial đã xong được bỏ qua.

| Thời điểm (UTC+7) | Phase | Trạng thái | Ghi chú / bước tiếp |
|---|---|---|---|
| 2026-12-07 | 0 — code | đang làm | Nhánh `feat/gpu-models`. Mốc 1: phòng thủ local (`scripts/local/guard.sh`, chặn `run --env local --scale dev\|full`), CI. |
| 2026-12-07 | 0 — code | xong | Mốc 2–5: model v3 + đường chấm chung (test khớp `_topk_rows`, `spark_metrics`), stage v3, checkpoint tar Silver/Gold, orchestrator `scripts/colab/overnight.sh` (trạng thái ở `.local/v3/`). Bước tiếp: phase `data` → `smoke` trên VM. |
| 2026-12-07 23:30 | 1 — VM | chờ máy | A100 (high-mem và thường) đều 503 Service Unavailable. Quyết định của chủ dự án: chỉ A100, thử tối đa 20 vòng (~5 phút/vòng); không có thì không chạy đêm nay, không chuyển L4. Drive do agent mount qua Chrome. |
| 2026-12-08 01:01 | 1 — VM | xong | Có A100 thường (40 GB VRAM, 89.6 GB RAM, 12 CPU) ở lượt 12/20. Code `7950c42` đã cài; test GPU trên VM 3/3 qua. Drive mount qua Chrome lúc 01:04. `implicit` không nạp được CUDA (lỗi ABI rmm) → iALS chạy CPU 12 luồng. |
| 2026-12-08 01:04 | 2 — data | đang chạy | ingest + game-meta, sau đó smoke → gold → train → … |
| 2026-12-08 01:10 | 2 — data, smoke | xong | Smoke end-to-end OK: cả 6 model GPU train → evaluate A/B → report, không lỗi (CU 1.4). Phát hiện: Spark ghi thư mục `dataset%3Dv28` nên checkpoint tar Silver/Gold không chạy (cũng là lý do v2 thiếu Silver/Gold trên Drive) → sửa ở `2cbb235`, áp dụng từ phase `train`. |
| 2026-12-08 01:11 | 3 — gold | đang chạy | silver xong 227 s. |
| 2026-12-08 01:17 | 3 — gold | xong | Gold khớp v2 tuyệt đối: users 3,001,426; items 30,715; train core 21,358,504; warm val 402,178; warm test 598,016; 100k eval users mỗi split. |
| 2026-12-08 01:21 | 4 — train (Spark) | đang chạy | popularity, CB xong (val ndcg@20 CB tốt nhất 0.0223, w_desc 1.0); ALS rank 32 đang fit (~22 phút). CU đã tiêu 2.2. |
| 2026-12-08 01:43 | 4 — train (Spark) | xong | Val ndcg@20: popularity, CB 0.0223, **ALS r32 0.0638** (R@20 0.141). Checkpoint tar Silver/Gold lên Drive đã chạy (9 bảng, có SHA-256). |
| 2026-12-08 01:54 | 5 — GPU | đang chạy | pop_recent xong (tốt nhất 30 ngày, val ndcg@20 0.0488). **EASE xong: λ=300, val ndcg@20 0.0809** (+27% so với ALS r32); Gram 311 s, mỗi λ 4 s. iALS đang chạy (CPU). CU đã tiêu 6.2. |
| 2026-12-08 02:23 | 5 — GPU | sự cố đã xử lý | iALS xong 8/8 (CPU, ~3.7 phút/fit), tốt nhất rank 64 / α 5 / reg 0.01: val ndcg@20 **0.0672** (> Spark ALS 0.0638, < EASE 0.0809). Orchestrator báo nhầm `incomplete` (đọc cả log lượt cũ) → dừng NEED_AGENT; sửa ở `14e3d6c`, chạy lại từ cb_emb. |
| 2026-12-08 02:29 | 5 — GPU | đang chạy | cb_emb xong: MiniLM embed 30.7k game 27 s; tốt nhất w_emb 0.5 → val ndcg@20 0.0226 (≈ CB TF-IDF 0.0223; embedding gần như không giúp, w_emb lớn còn tệ hơn). SASRec d64: epoch 6 val ndcg (20k user) **0.0867** — đang dẫn, ~55 s/epoch. CU 11.8. |
| 2026-12-08 02:50 | 5 — GPU | xong | **SASRec d128: val ndcg@20 0.0954** (tốt nhất, early stop, ~55 s/epoch), d64 0.0915. **Two-Tower d128: 0.0821**, d64 0.0805 (~6 s/epoch). Mọi grid đã xong, không trial nào lỗi. Xếp hạng val: SASRec > Two-Tower ≈ EASE (0.0809) > iALS 0.0672 > Spark ALS 0.0638 > pop_recent 0.0488 > CB/CB-emb ~0.022. |
| 2026-12-08 02:50 | 6 — refit | đang chạy | Spark refit (pop, CB, ALS r32 trên train+val), sau đó evaluate-v3 từng model (A + refit B), evaluate Spark, report. CU 15.0. |
| 2026-12-08 03:32 | 6–7 — refit, evaluate, report | **xong** | Mọi phase xong, VM đã stop (`sessions` trống). Tổng CU **22.2** / trần 100. Báo cáo: `reports/benchmark_v3.md` (+ `reports/v3/*.json`). Kiểm chứng: Spark popularity test A R@20 0.0565 và ALS 0.1246 khớp v2. |

## Kết quả (test, chấm một lần)

| Model | test A R@20 | test A NDCG@20 | test B (refit) R@20 | test B NDCG@20 |
|---|---|---|---|---|
| **SASRec d128** | **0.2097** | **0.0928** | **0.2187** | **0.0980** |
| EASE λ300 | 0.1494 | 0.0661 | 0.1579 | 0.0703 |
| Two-Tower d128 | 0.1487 | 0.0661 | 0.1571 | 0.0702 |
| pop_recent 30 ngày | 0.1335 | 0.0540 | 0.1456 | 0.0753 |
| iALS r64 | 0.1266 | 0.0566 | 0.1320 | 0.0594 |
| Spark ALS r32 (v2) | 0.1246 | 0.0556 | 0.1303 | 0.0581 |
| Popularity (v2) | 0.0565 | 0.0234 | 0.0564 | 0.0237 |
| CB + MiniLM | 0.0451 | 0.0202 | 0.0469 | 0.0210 |
| CB TF-IDF (v2) | 0.0440 | 0.0196 | 0.0460 | 0.0205 |

Sự cố trong đêm: A100 hết máy ~2 giờ (503, có máy ở lượt 12/20); checkpoint Silver/Gold không chạy do tên thư mục bị mã hoá URL (đã sửa); orchestrator báo nhầm `incomplete` (đã sửa). `implicit` không có CUDA trên Colab → iALS chạy CPU.

## Xuất top-K cho nhánh streaming (Kafka)

Bundle demo v2 không dùng được cho hit-rate: `run_recommend` che mọi game user đã review, kể cả review giai đoạn test
(0 hit / 199.229 review tích cực của replay). v3 chỉ lưu top-K protocol A. Stage mới xuất top-20 **protocol B**
(refit train+val, mask trước 2022-11-01) cho 100k user test: `stream-topk` (sasrec, ease, pop_recent),
`stream-als` (Spark ALS r32), `stream-bundle` → `artifacts/<run>/stream/`. Chạy:
`PHASES="stream.sasrec stream.ease stream.pop_recent stream.als stream.bundle" scripts/colab/overnight.sh`, rồi
`verify_stream.py` → `publish_stream.py` (HF `replay/`). Đồng nghiệp lấy bằng `fetch_stream.py`.

| Thời điểm (UTC+7) | Phase | Trạng thái | Ghi chú / bước tiếp |
|---|---|---|---|
| 2026-12-08 | stream — code | xong | Stage + script + test. Bước tiếp: chạy trên Colab (profile quan, A100). |
| 2026-12-08 11:47 | stream — Colab | **xong** | A100 có ở lượt 5 (503 ×4; nghỉ giữa lượt rút còn 60 s qua `VM_SLEEP`). Drive auth do chủ dự án bấm. sasrec 9 phút, ease 6, pop_recent 0.5, Spark ALS 21 (refit) + 0.2 (top-K), bundle 0.5. VM đã stop. CU **5.5**. R@20 khớp benchmark B tuyệt đối cho cả 4 mô hình. |
| 2026-12-08 | stream — HF | **xong** | `verify_stream.py` ok, đã publish vào HF `replay/` (topk 9.8 MB, catalog 1.2 MB); `fetch_stream.py` tải ẩn danh, SHA khớp. |

Hit-rate tham chiếu trên replay (160.151 review tích cực của 100k user; theo từng review):

| Mô hình | hit-rate | R@20 test B |
|---|---|---|
| **SASRec** | **0.1810** | 0.2187 |
| EASE | 0.1401 | 0.1579 |
| Spark ALS | 0.1141 | 0.1303 |
| pop_recent | 0.1131 | 0.1456 |

Theo tuần không giảm rõ rệt (SASRec 0.15–0.21). Tuần 21/11 (Steam Autumn Sale) có 51.773 review (≈4× tuần thường),
SASRec 0.209 và pop_recent 0.164 (gấp đôi tuần thường): gợi ý theo độ phổ biến gần đây trúng hơn khi có sự kiện.
