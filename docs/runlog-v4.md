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
