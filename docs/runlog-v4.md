# Runlog v4 — warm-only / full / cold-only, CI 95%, hybrid cho production

Chạy trên lake của run v3 `20261207T160150Z-1aed5df-v3full` (Silver/Gold/`models/` khôi phục từ Drive, không
ingest lại). Code: `src/steam_rec/pipelines/eval_v4.py`. Orchestrator: `VER=v4 scripts/colab/overnight.sh` (state
`.local/v4/`, session `steam-rec-v4`, profile quan, A100 thường, trần 40 CU).

**Định nghĩa (chốt trước khi xem test):** item lạnh = game catalog ngoài item lõi, có trước mốc cắt (min(ngày phát
hành, review đầu)); `new` = chưa có review tích cực trước t_val, còn lại `tail`. View: warm = đúng 100k user v3,
target warm; full = 100k user lõi có target bất kỳ; cold = 100k user lõi có target lạnh. CI: Poisson bootstrap
1000 lần theo user; Δ = paired bootstrap so với SASRec. Hybrid chọn trên val A: max val full ndcg@20 với điều kiện
val warm ≥ 0,98 × SASRec.

**Phase:** `v4.dry` (2k user, 1 epoch) → `v4.targets` → `v4.rescore` (gate: tái lập đúng test A của v3) →
`v4.fit.{sasrec, ease, cb_ext, two_tower_cold, pop_recent_ext, pop_recent, ials}` (A + B, tham số đã chọn ở v3) →
`v4.report` (hybrid + CI) → tải báo cáo, stop VM.

| Thời điểm (UTC+7) | Phase | Trạng thái | Ghi chú / bước tiếp |
|---|---|---|---|
| 2026-12-08 | 0 — code | xong | PR #6 (infra) đã merge vào main. Nhánh `feat/eval-v4`. 11 unit test mới, gồm end-to-end fit → rescore → report (numpy) và stage targets trên Spark. Thêm `v4.fit.ials`. Bước tiếp: xin A100. |
| 2026-12-08 23:45 | 1 — VM | đang chạy | A100 thường có ở lượt 4/30 (23:16). Bootstrap lần 1 lỗi SSL; lần 2 client `colab exec` treo 27 phút dù `--timeout 900` → kill đúng PID client, orchestrator tự thử lại. CU đã tiêu ~4 (173,45 → 169,47). |
| 2026-12-08 23:51 | 1 — Drive | xong | Sửa `drivemount.sh` (mount nhầm session v3, `c001068`); agent bấm Allow qua Chrome (tài khoản quan), mount OK. |
| 2026-12-09 00:08 | 2 — dry, targets, rescore | xong | `v4.dry` qua (2k user). Targets: 46.418 item mở rộng (15.703 game lạnh); test: warm 100k (đúng user v3), full 100k, cold 86.345 user (91.168 target lạnh vs 189.631 warm). **Gate rescore qua tuyệt đối**: top-K A của v3 chấm lại khớp v3 cho mọi model, target warm trùng 100%. Lưu ý: val chỉ có 1.482 user có target lạnh (94.156 review val rơi vào game phát hành sau t_val nên bị loại) → tune hybrid cho cold trên val có ít tín hiệu. CU 2,4. |
| 2026-12-09 00:14 | 3 — fit.sasrec | đang chạy | SASRec A (6 epoch, 324 s): test warm ndcg@20 0,0928 (= v3), full 0,0789, cold 0. Đang refit B. |
| 2026-12-09 00:30 | 3 — fit | đang chạy | sasrec xong (B: warm 0,0978 ≈ v3 0,0980, full 0,0833). EASE A: warm 0,0661 (= v3), full 0,0566; đang refit B. Tiếp: cb_ext, two_tower_cold, pop_recent_ext, pop_recent, ials. |
| 2026-12-09 00:46 | 3 — fit | đang chạy | Xong: ease (B), cb_ext, two_tower_cold, pop_recent_ext. Test cold ndcg@20: **pop_recent_ext B 0,347** (game mới đang hot của tháng 10 chiếm phần lớn target lạnh; A chỉ 0, vì A không thấy dữ liệu val), cb_ext 0,012, two_tower_cold ~0,001 (early stop ở epoch 1: ID-dropout làm warm val giảm dần, nên phần content gần như chưa học). Client `exec` của pop_recent treo trước khi chạy → kill đúng PID, orchestrator chạy lại. CU 6,4. |
| 2026-12-09 01:06 | 4 — report | **xong** | Mọi phase xong, VM đã stop (`sessions` trống). Tổng CU **15,2** (173,45 → 158,29; gồm ~4 CU VM chạy không lúc bootstrap treo). Báo cáo: `reports/benchmark_v4.md`, `reports/v4/*.json`. |

## Kết quả (test, CI 95% bootstrap; chi tiết `reports/benchmark_v4.md`)

| Hệ (protocol B, refit train+val) | warm ndcg@20 | full ndcg@20 | cold ndcg@20 | Δ full so với SASRec |
|---|---|---|---|---|
| SASRec | 0,0978 [0,0964; 0,0990] | 0,0833 [0,0822; 0,0845] | 0 | — |
| **H1: RRF SASRec + 0,25·EASE** (được chọn trên val) | **0,1004** | 0,0855 | 0 | +0,0022 [+0,0017; +0,0028] |
| H2: H1 + 1 slot `pop_recent_ext` (xu hướng toàn catalog) | 0,0986 | **0,0943** | 0,0640 | **+0,0110 [+0,0104; +0,0117]** |
| H2: H1 + 1 slot `two_tower_cold` | 0,0986 | 0,0857 | 0,0093 | +0,0024 |
| `pop_recent_ext` đơn lẻ | 0,0331 | 0,0842 | **0,3471** | +0,0009 (không ý nghĩa) |
| `cb_ext` (content) | 0,0140 | 0,0141 | 0,0120 | −0,0692 |

Nhận xét:
1. **Warm-only** tái lập v3 (SASRec A 0,0928, EASE 0,0661, iALS 0,0566). Mọi model CF mất khoảng 15% khi chuyển sang **full** (SASRec B 0,0978 → 0,0833); **cold-only** = 0 đúng như định nghĩa.
2. **Cold-only:** target lạnh ở test gần như toàn là game mới phát hành (cold-new). Popularity gần đây trên toàn catalog (`pop_recent_ext`, B) bắt được 0,347. Model content yếu: cb_ext 0,012, two_tower_cold khoảng 0,001; Two-Tower ID-dropout early stop ở epoch 1.
3. **Hybrid chọn theo quy tắc chốt trước (val A) là H1** (RRF SASRec + EASE): cải thiện nhỏ nhưng có ý nghĩa ở mọi view warm/full, cả A lẫn B.
4. **Hạn chế của bước chọn:** val không có tín hiệu lạnh (chỉ 1.482 user; game phát hành sau t_val bị loại; protocol A không thấy độ phổ biến của tháng 9–10). Vì vậy quy tắc không chọn H2 + `pop_recent_ext`, dù trên test B biến thể này tăng full +0,011 (≈ +13%) mà warm chỉ giảm 1,8% so với H1. Đây là **quan sát hậu kiểm**, cần xác nhận bằng val kiểu rolling (refit tới t_val, chấm cửa sổ ngay sau đó) trước khi chọn chính thức cho production.
5. H3 blend với β ≤ 0,75 không chèn được game lạnh nào: β/(60+1) < 1/(60+20). Lưới β nên mở rộng lên > 1 ở lần sau.

**Đề xuất production:** SASRec + EASE (RRF, w=0,25) cho phần warm, cộng 1 slot "game mới đang hot" từ `pop_recent_ext` refit hằng ngày. Cần kiểm chứng lại bằng val rolling (mục 4).

## v4.1 — hoàn thiện theo plan (2026-12-09)

Plan: `~/.claude/plans/ho-n-thi-n-v4-r-i-validated-cosmos-of-2c800648-9613-4489-b138-51bb94707c9e.md`. Code `98c6e20`.

Phần bổ sung:
- **Model:** `cb_emb_ext` (item-kNN v3 trên 46k item mở rộng), `two_tower` (v3, có chấm item lạnh; kiêm gate tái lập v3),
  `two_tower_cold_fx` (ID-dropout 0,5, số epoch cố định của v3).
- **Hybrid:**
  - H1 thêm Two-Tower và được chọn theo val full;
  - H3 mở rộng β > 1;
  - H4 là model đơn lẻ;
  - H5 dùng slot thích ứng theo tỉ lệ game mới trong lịch sử user;
  - H6 `new_hot`: slot "game mới đang hot", định nghĩa theo ngày phát hành (review tích cực đầu tiên) bất kể game có
    nằm trong lõi hay không, nên val có tín hiệu.
- **Báo cáo:** thêm @10, coverage, Δ warm.
- **Code phụ trợ:**
  - stage `v4-weights` (SASRec B kèm `state_dict`);
  - `trap` stop VM trong `overnight.sh`.

Lệnh chạy:

```
VER=v4 V4SET=b V4_CU_CAP=18 VM_ROUNDS=30 VM_SLEEP=60 KEEP_VM_ON_FAIL=1 scripts/colab/overnight.sh
```

Profile quan, A100. Số dư lúc bắt đầu: 158,29 CU.

| Thời điểm (UTC+7) | Phase | Trạng thái | Ghi chú |
|---|---|---|---|
| 2026-12-09 17:08 | 1 — VM | chờ A100 | 3/30 lượt đều 503 (Service Unavailable), tự thử lại mỗi ~4 phút. CU 0 (158,29). |
| 2026-12-09 17:20 | 1 — VM | xong | A100 thường có ở lượt 7/30. Bootstrap `98c6e20` OK. |
| 2026-12-09 17:24 | 1 — Drive | xong | OAuth qua Chrome (quan): Google đòi xác minh 2 bước, chủ dự án bấm trên điện thoại; agent bấm "Tiếp tục". `drivemount.sh enter` báo lỗi nhưng `status.py` thấy DRIVE True → chạy lại orchestrator. |
| 2026-12-09 17:24 | 2 — dry2 | đang chạy | 2k user, 1 epoch: two_tower, cb_emb_ext, two_tower_cold_fx, weights.sasrec, report (force). Usage 9,59 CU/giờ. |
| 2026-12-09 17:38 | 3 — fit | đang chạy | dry2 qua. two_tower xong: gate tái lập v3 qua (A warm 0,066108 = v3), cold A 0,0062. cb_emb_ext A: cold test 0,0110 (val cold 0,029); đang refit B. CU 2,2 (156,08). |
| 2026-12-09 17:53 | 4 — report2 | đang chạy | two_tower_cold_fx xong. weights.sasrec: refit B tái lập đúng (lệch 0), `state_dict` lưu ở `v4/weights/sasrec_B.pt` (Drive). Report: tune hybrid 37 s, protocol A 153 s, đang chạy B. CU 4,6 (153,70). |
| 2026-12-09 17:54 | 5 — xong | **xong** | report2 xong, tải báo cáo, VM đã stop (`sessions` trống). Tổng **4,6 CU** (158,29 → 153,70). Gate: H1 khớp v4.0 (A warm 0,0948; B full 0,0855), model cũ giữ nguyên số, SASRec B refit lệch 0 (`state_dict` 16,8 MB: `v4/weights/sasrec_B.pt` trên Drive, SHA-256 trong `reports/v4/sasrec_B.json`). |

### Kết quả v4.1 (test B, ndcg@20; chi tiết `reports/benchmark_v4.md`, tóm tắt `reports/v4-tom-tat.md`)

1. **Model content mới vẫn yếu với game lạnh.**
   - Cold ndcg@20: `cb_emb_ext` 0,011; `two_tower` (v3 cộng content lạnh) 0,006; `two_tower_cold_fx` 0,003.
   - Để so sánh, popularity game mới (`pop_recent_ext`) đạt 0,347.
   - Cho Two-Tower học đủ epoch không giúp được, vì ID-dropout làm giảm warm mà cold không tăng.
2. **H1 vẫn là hệ được chọn trên thực tế.**
   - Theo quy tắc, v4.1 chọn `H5_adaptive:new_hot90(2)`. Trên val, hệ này chỉ hơn H1 0,00006, tức là hoà.
   - Trên test B: full 0,0857 so với H1 0,0855.
   - H1 chọn theo val full vẫn ra EASE 0,25 và Two-Tower 0, nên thêm Two-Tower vào RRF không giúp.
3. **Slot "game mới đang hot" (H2 + `new_hot`/`pop_recent_ext`, m = 1):**
   - test B: full +0,011 [+0,0104; +0,0117] so với SASRec, warm 0,0986 (−1,8% so với H1);
   - test A: không lợi (0,0803 so với H1 0,0806), vì model A chỉ thấy dữ liệu đến t_val nên không biết game phát hành tháng 9–10;
   - val: −0,0003.
4. **Vì sao val không xác nhận được slot này (bảng chẩn đoán):**
   - Ở val, phần lớn game mới phát hành đã nằm trong index CF: 949 trong index, 464 lạnh, nên SASRec đã tự gợi ý được.
   - Ở test thì ngược lại: 281 trong index, 1.199 lạnh.
   - Lợi ích của slot vì thế phụ thuộc vào việc index CF cũ đến đâu khi phục vụ, tức là chu kỳ retrain. Đánh giá offline với
     một mốc cố định không trả lời được câu này. Cần A/B hoặc mô phỏng theo chu kỳ retrain thật.
5. **H3 (trộn theo hạng) là kiểu "tất cả hoặc không":**
   - β < 0,76: không chèn game lạnh nào.
   - β ≥ 1: game lạnh chiếm phần đầu list; val warm 0,095 → 0,069 (β = 1), rồi về khoảng 0 khi β ≥ 1,5.
   - Slot cố định (H2) là cách trộn hợp lý hơn.
   - H4 (Two-Tower lạnh đơn lẻ) cho val warm 0,074–0,081, dưới ngưỡng 0,0936.
6. **Không chạy `spark_a`:** CF chỉ cho warm và đã có trong benchmark v3; cold = 0 theo định nghĩa.

## Xuất top-K v4.1 cho streaming (11/12/2026)

Mục tiêu: dashboard Kafka theo dõi đúng các hệ của v4.1 thay vì 4 model v3. Stage `v4-stream`
(`eval_v4.run_v4_stream`) dựng lại top-20 từ candidate protocol B test đã lưu, **không fit lại**, cho 100k user của
view `full`. 5 hệ: `sasrec`, `ease`, `pop_recent_ext`, `h1` (mặc định), `h1_new_hot` (H1 + 1 slot `new_hot30`,
phương án C). Bỏ ALS vì không có trong v4 và không cùng tập user.

| Mốc | Sự kiện |
|---|---|
| 10:40 | `VER=v4 PHASES=v4.stream COLAB_GPU=cpu COLAB_HIGHMEM=1 V4_CU_CAP=3`: VM CPU high-mem (54,8 GB RAM, 8 CPU) có ngay lượt đầu |
| 10:42 | `NEED_DRIVE_AUTH`, Google đòi 2FA, chủ dự án nhấn trên điện thoại; agent hoàn tất mount |
| 10:43–10:52 | Restore Silver/Gold (40 s) rồi artifact từ Drive (khoảng 8 phút, chậm nhất) |
| 10:53 | Dựng 5 hệ trong 8,5 s; **gate khớp tuyệt đối** ndcg@20 warm/full của `benchmark_v4.md` cho cả 5 hệ; tải 3 file (15 MB), stop VM |

CU: < 0,05 (152,90 → 152,86). Bundle: 10 triệu dòng, 13,1 MB; catalog 46.418 game (cờ `indexed`).

Đáp án hit-rate (`verify_stream.py`, phát lại toàn bộ replay, 153.695 review tích cực của 100k user):

| Hệ | Hit-rate | Hit game lạnh |
|---|---|---|
| sasrec | 0,1638 | 0 |
| ease | 0,1269 | 0 |
| **h1** | **0,1692** | 0 |
| pop_recent_ext | 0,1165 | 8.253 |
| **h1_new_hot** | **0,1974** | 5.154 |

- H1 hơn SASRec ở 8/9 tuần, khớp offline.
- `h1_new_hot` hơn H1 17% tổng, nhưng lợi thế giảm từ +0,060 (tuần đầu) xuống +0,003 (tuần cuối): danh sách
  `new_hot` đóng băng ngày 01/11 cũ dần. Online xác nhận điều val không trả lời được: slot này cần làm mới thường xuyên.
- Đã publish lên HF `paingoat/steam-rec-demo/replay/` (ghi đè bản v3, còn trong lịch sử commit của HF) và kiểm tra lại
  bằng `fetch_stream.py`: SHA khớp, đủ 5 hệ.
- E2E Docker trên máy local (11:00–11:08): Kafka + producer (2.284.830 review, 19,8 s) + `stream_job --once`
  (46 batch, driver 1,5 GB, không bật `kafka-ui` vì RAM trống chỉ khoảng 5 GB) → `check_reference.py`:
  **exact match** cho cả 5 hệ và mọi tuần. Image Spark job 1,67 GB, Kafka 4.1.0. Đã tắt stack sau khi chạy (`data/stream/` giữ lại cho dashboard).


## Serving bundle v4.1 + model legacy theo protocol B (14/12/2026)

Mục tiêu: một bundle phục vụ duy nhất cho web, CLI và Kafka (`serving_v41/`, 15 hệ, mỗi model một file), chạy lại 3
model Spark của v2 (ALS, CB TF-IDF, popularity toàn thời gian) theo protocol B v4.1. Nhánh `feat/serving-v41`, profile
`quan`, session `steam-rec-v4`, VM CPU high-mem (0,26 CU/giờ), trần 2 CU.
`VER=v4 COLAB_GPU=cpu COLAB_HIGHMEM=1 V4_CU_CAP=2 PHASES="v4.dry3 v4.legacy v4.report3 v4.serving" scripts/colab/overnight.sh`

| Mốc | Phase | Trạng thái | Ghi chú |
|---|---|---|---|
| 16:38 | VM | xong | CPU high-mem có ngay lượt đầu. Số dư 152,86 CU. |
| 16:40 | Drive | xong | OAuth Drive qua Chrome (quan), không bị hỏi 2FA. |
| 16:41 | v4.dry3 | đang chạy | Silver/Gold khôi phục trong 40 s, đang chép artifact từ Drive. |
| 16:51 | v4.dry3 | lỗi → sửa | Legacy dry qua (popularity warm 0,0225, CB 0,0244 trên 2k user), report qua; v4-serving lỗi StopIteration khi thiếu h1 (dry không có EASE). Sửa fallback model mặc định, chạy lại. |
| 16:53 | v4.dry3 | xong | Chạy lại: legacy (marker có sẵn), report và serving dry qua; gate dry của 10 hệ có candidate đều khớp. CU 0,1. |
| 16:55 | v4.legacy | đang chạy | `popularity_all`: warm 0,023733 = v3 B 0,023733 (lệch 5e-7, gate qua); full 0,020173. |
| 16:57 | v4.legacy | thiếu ALS | `cb_tfidf`: warm 0,020491 = v3 0,020491 (gate qua); full 0,017425. **ALS không chạy**: biến `MODELS` của dry3 còn trong kernel (kernel giữ `os.environ` giữa các exec) nên phase chỉ thấy 2 model. Sẽ chạy lại với `MODELS` ghi rõ. |
| 17:09 | v4.report3, v4.serving | thiếu ALS | Report3 qua: mọi dòng cũ của metrics.json giữ nguyên, thêm `cb_tfidf`, `popularity_all`. Serving: 14 hệ qua gate, dừng vì thiếu `als_spark` (đúng thiết kế). Sửa phase, chạy lại legacy → report3 → serving. |
| 17:10 | v4.legacy | đang chạy | Kernel khởi động lại (code mới), `popularity_all` và `cb_tfidf` bỏ qua (đã có), Spark ALS refit train+val bắt đầu. balance: 152.70 CU. |
| 17:32 | v4.legacy | xong | `als_spark` refit 22 phút: warm 0,05827 (v3 B 0,0581, lệch 0,00017 ≤ 0,002, gate qua), full 0,0498, cold 0. |
| 17:41 | v4.report3 | xong | `metrics.json`: 40 dòng A và 40 dòng B cũ **không đổi**, thêm 3 dòng B legacy. `benchmark_v4.md` tải về dạng notebook (Jupyter), chuyển lại bằng `scripts/colab/md_from_download.py`. |
| 17:44 | v4.serving | xong | Gate ndcg@20 warm/full/cold khớp `metrics.json` B (≤ 1e-5) cho **cả 15 hệ**. Bundle 48,2 MB, 100k user. |
| 17:45 | — | VM đã dừng | `sessions` trống. Tổng **0,3 CU** (152,86 → 152,57). Tải về `data/inbox/serving/<run>-v41` (47 MB). |
| 17:50 | verify (local) | xong | `verify_serving.py`: SHA, schema, 15 × 100k × 20 dòng; hit-rate tham chiếu của 5 hệ cũ **trùng từng hit** với bản 11/12 (h1 26.001, sasrec 25.182, ...). Lần đầu bị guard kill (ghép 30 triệu dòng), sửa thành từng hệ một. |

Model legacy, protocol B (test, 100k user mỗi view):

| Hệ | warm ndcg@20 | full ndcg@20 | cold | hit-rate Kafka | v3 B warm (gate) |
|---|---|---|---|---|---|
| als_spark | 0.0583 | 0.0498 | 0 | 0.1040 | 0.0581 (lệch 0.00017) |
| popularity_all | 0.0237 | 0.0202 | 0 | 0.0450 | 0.0237 (lệch 5e-7) |
| cb_tfidf | 0.0205 | 0.0174 | 0 | 0.0365 | 0.0205 (lệch 2e-7) |
| 18:00 | HF | xong | `publish_serving.py` → `paingoat/steam-rec-demo/serving/v4.1/`; `fetch_serving.py` tải lại khớp SHA (47 MB). |
| 18:10 | web | xong | Backend trên bundle thật: khởi động 0,83 s, RSS 331 MB lúc rảnh (trước: 874 MB với 5 hệ), khoảng 550 MB sau khi nạp mọi hệ; 4 vòng × 600 request song song không lỗi, RAM không tăng. Chrome: dropdown 15 hệ (5 nhóm), bảng About khớp benchmark, Similar Titles có game mới. |
| 18:20 | Kafka E2E | xong | Producer 2.284.830 msg / 16,7 s; `stream_job --once` 46 batch (~45 s); `check_reference`: **exact match 15 hệ, mọi tuần**. |
| 18:30 | re-rank | xong | "I just played this" → `steam.web.events` → consumer của backend: vòng đi-về 3,7 ms; backend khởi động lại vẫn khôi phục event từ topic; Reset gửi event `clear`. |
| 18:40 | re-rank offline | xong | `streaming.rerank_eval` (H1): hit@20 đóng băng 0,1692 (= đáp án); hit@10 đóng băng 0,1082 → re-rank 0,1089 (λ 0,01), 0,1089 (λ 0,003), 0,1080 (λ 0,03). Tăng nhỏ, λ xem trên chính replay. |

## Bundle cho "Because you played X" và trang lịch sử (14/12/2026, tối)

Thêm vào serving bundle: `history.parquet` (review trước 01/11/2022 của 100k user, từ Silver, có giờ chơi) và
`item_neighbors.parquet` (top-50 hàng xóm EASE protocol B của mỗi game trong index; gate: chấm lại view warm bằng ma trận
B phải ra ndcg của report). Nhánh `feat/because-you-played`, profile `quan`, VM CPU high-mem, trần 2 CU.
`VER=v4 COLAB_GPU=cpu COLAB_HIGHMEM=1 V4_CU_CAP=2 PHASES=v4.serving scripts/colab/overnight.sh`

| Mốc | Phase | Trạng thái | Ghi chú |
|---|---|---|---|
| 21:11 | VM | xong | CPU high-mem có ngay lượt đầu. Số dư 152,57 CU. |
| 21:13 | Drive | 2FA | Google đòi xác minh 2 bước (số 37 trên điện thoại); chủ dự án bấm, OAuth xong. `drivemount.sh enter` báo "mount failed" nhưng orchestrator kiểm tra lại thấy Drive đã mount. |
| 21:18 | v4.serving | đang chạy | Khôi phục lake, dựng 15 hệ, history, EASE B (CPU) + gate. 152,55 CU, 0,26 CU/giờ. |
| 21:20 | v4.serving | thử lại | Client `colab exec` lúc 21:18:50 lỗi kết nối và treo, kernel vẫn IDLE. Kill đúng PID client; orchestrator thử lại, 21:21:57 kernel BUSY với `run_stage.py`. |
| 21:28 | v4.serving | đang chạy | Kernel BUSY (`run_stage.py` từ 21:21:57, đang khôi phục lake/artifact từ Drive). 152,51 CU, 0,26 CU/giờ. |
| 21:37 | v4.serving | đang chạy | 15 hệ dựng lại; history 21 s; Gram EASE 35 s (RAM 14,9 GB); đang nghịch đảo ma trận (λ = 300). 152,47 CU. |
| 21:48 | v4.serving | đang chạy | Vẫn đang nghịch đảo Gram EASE trên CPU (từ 21:36, ~11 phút). Kernel BUSY. 152,42 CU. |
| 21:51 | v4.serving | xong | Nghịch đảo Gram EASE trên CPU 13 phút (RAM đỉnh 40 GB). **Gate EASE khớp tuyệt đối**: warm ndcg@20 0,070268 = report. Hàng xóm 9 s. Bundle 65,6 MB. |
| 21:53 | — | VM đã dừng | `sessions` trống. Tổng **0,17 CU** (152,57 → 152,40). 21 file cũ của bundle **giống hệt từng byte**, thêm `history.parquet` (1.368.817 dòng, 100k user) và `item_neighbors.parquet` (30.715 game × 50). |
| 22:05 | verify, HF | xong | `verify_serving.py --expect` bản cũ: 15 hệ giữ đúng từng hit; publish lên HF `serving/v4.1/`, `fetch_serving.py` khớp SHA. |
| 22:20 | web, đánh giá | xong | Chrome: 2 hàng "Because You Played" (4 thẻ/trang, mũi tên, chấm trang), menu tài khoản, `/history` (user 9754: 40 review, 16 tiêu cực). `because_eval`: hit-rate 0,0582 / 0,0572, gộp 0,1044 (H1 top-20 0,1692); 5.531 hit ngoài H1. |
