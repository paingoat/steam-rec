# Tóm tắt v4 / v4.1: đánh giá warm, full, cold và hybrid cho production

Run `20261207T160150Z-1aed5df-v3full`, 100k user test. Chỉ số là ndcg@20 kèm CI 95% (bootstrap 1000 lần theo user).

> Từ 24/12/2026, hệ **H1** trong báo cáo này có tên là **Fusion** (ID `h1`), và `h1_new_hot` không còn được phục vụ.
> Nội dung bên dưới giữ nguyên như lúc chạy.

Tổng CU: v4.0 tốn 15,2, v4.1 tốn 4,6, tổng **19,8 CU**. Chi tiết: `reports/benchmark_v4.md`, `docs/runlog-v4.md`.

## Kết luận

1. **Đưa game lạnh vào đánh giá thì mọi model CF giảm khoảng 15%.** Ví dụ SASRec giảm từ 0,098 (warm) xuống 0,083 (full).
   - 16% target test là game mới phát hành.
   - CF không gợi ý được các game này vì chúng chưa có trong index.
2. **Model content không giải được bài toán game lạnh.**
   - Đã thử 5 model content: TF-IDF, MiniLM kNN, và ba biến thể Two-Tower.
   - Model tốt nhất trong số đó chỉ đạt cold 0,012.
   - Trong khi đó, chỉ đếm "game mới đang hot" (popularity 30 ngày) đã đạt **0,347**. Game lạnh mà user chơi gần như toàn là game mới
     phát hành đang nổi.
3. **Hệ warm tốt nhất là H1: SASRec + 0,25·EASE trộn bằng RRF.**
   - Hệ này hơn SASRec một chút nhưng có ý nghĩa thống kê ở mọi view.
   - H1 được chọn trên val ở v4.0. Khi mở rộng lên 185 cấu hình ở v4.1, không cấu hình nào hơn H1 quá 0,00001 ndcg@20
     full trên val, nên giữ H1 vì đơn giản hơn.

## Các hệ chính (test, protocol B: refit train+val)

| Hệ | warm | full | cold | Δ full so với SASRec |
|---|---|---|---|---|
| SASRec | 0,0978 | 0,0833 | 0 | — |
| **H1 = SASRec + 0,25·EASE (RRF)** | **0,1004** | 0,0855 | 0 | +0,0022 [+0,0017; +0,0028] |
| H1 + 1 slot "game mới đang hot" | 0,0986 | **0,0943** | 0,064 | **+0,0110 [+0,0104; +0,0117]** |
| Popularity game mới (đơn lẻ) | 0,0331 | 0,0842 | **0,347** | +0,0009 (không ý nghĩa) |
| Two-Tower (content cho game lạnh) | 0,0662 | 0,0574 | 0,006 | −0,026 |
| CB MiniLM kNN (`cb_emb_ext`) | 0,0122 | 0,0123 | 0,011 | −0,071 |
| Spark ALS (legacy v2, refit train+val) | 0,0583 | 0,0498 | 0 | −0,034 |
| Popularity toàn thời gian (legacy v2) | 0,0237 | 0,0202 | 0 | −0,063 |
| CB TF-IDF (legacy v2) | 0,0205 | 0,0174 | 0 | −0,066 |

## Quyết định (đã chốt 12/12/2026)

- **Hệ mặc định là H1** (SASRec + 0,25·EASE, RRF), hệ được chọn đúng quy tắc đã chốt trước.
- **Slot "game mới đang hot" theo phương án C:** 1 slot ở hạng 20 (game phát hành ≤ 30 ngày), để sau cờ bật/tắt và A/B
  test. Bật slot nếu chu kỳ retrain dài hơn khoảng 2 tuần; khi bật thì làm mới danh sách hằng ngày.
- Web, `steam-rec demo` và Kafka dùng chung **serving bundle v4.1** (14/12): top-20 của 15 hệ (gồm 3 model legacy),
  mặc định H1, chọn hệ bằng dropdown đọc từ manifest; hit-rate Kafka của cả 15 hệ khớp tuyệt đối đáp án.

Phần dưới là lý do. Câu hỏi đặt ra là **có thêm 1 slot "game mới đang hot" vào cuối top-20 hay không**.

Lợi và hại:
- **Lợi:** trên test, full tăng +0,011, tức +13% so với SASRec. Game mới bắt đầu được gợi ý (cold 0 → 0,064).
- **Hại:** warm giảm 1,8% so với H1, nhưng vẫn cao hơn SASRec.

Điều chưa chắc chắn: **val không xác nhận được** lợi ích này (val −0,0003). Lý do:
- Ở val, game mới đã nằm trong index CF (949 trong index so với 464 lạnh), nên SASRec tự gợi ý được.
- Ở test thì ngược lại (281 so với 1.199), vì index đóng băng 2 tháng.

Vì vậy lợi ích **phụ thuộc vào chu kỳ retrain**:

| Phương án | Khi nào hợp |
|---|---|
| **A. Chỉ H1** | Retrain CF thường xuyên (≤ 1–2 tuần), game mới vào index nhanh |
| **B. H1 + 1 slot `new_hot`** (đếm popularity hằng ngày, rất rẻ) | Index CF cập nhật chậm (hằng tháng), như kịch bản test |
| **C. B có cờ bật/tắt + A/B test** (đề xuất) | Chưa biết chu kỳ retrain. Có thể chạy offline trước bằng "val rolling": refit tới t_val, chấm ngay cửa sổ sau |

Đề xuất ban đầu là C, và đây là phương án đã chốt (xem đầu mục).
Việc còn lại: chọn chu kỳ retrain, chạy "val rolling" hoặc A/B test để quyết định có bật slot hay không.

## Bằng chứng online (Kafka, 11/12)

Phát lại 2 tháng review giai đoạn test (153.695 review tích cực của 100k user) qua top-20 đóng băng ngày 01/11:

- H1 0,1692 > SASRec 0,1638 > EASE 0,1269 (H1 hơn SASRec ở 8/9 tuần).
- **H1 + 1 slot `new_hot`: 0,1974 (+17% so với H1)**, trong đó 5.154 hit là game lạnh.
- Nhưng lợi thế giảm từ +0,060 ở tuần đầu xuống +0,003 ở tuần cuối, vì danh sách "game mới đang hot" cũng bị đóng
  băng. Nếu bật slot (phương án B/C), danh sách này phải làm mới thường xuyên, ví dụ hằng ngày. Việc này rẻ, vì
  streaming đã đếm game hot theo ngày.

## Hạn chế

- **Biến thể thiết kế sau khi xem test:** H5, H6 (`new_hot`) và β > 1 được thêm sau khi đã thấy kết quả test của v4.0. Bước
  chọn vẫn chỉ dùng val.
- **CF ở protocol B vẫn dùng index cũ** (cùng index với v3, để so sánh được).
- **Không xét user hoàn toàn mới.** Phần này đã có `Demo.for_new_user` lo.
- Spark ALS / CB TF-IDF / popularity toàn thời gian đã chạy lại theo protocol B v4.1 (14/12, stage `v4-legacy`, cùng
  user, mask, catalog): warm khớp v3, full ALS 0,0498, popularity 0,0202, CB 0,0174, cold 0 (chỉ chấm game warm).

## Kèm theo

- Weight SASRec (protocol B, 6 epoch) ở `v4/weights/sasrec_B.pt` trên Drive (tài khoản quan), SHA-256 ghi trong
  `reports/v4/sasrec_B.json`. Refit lại cho đúng số đã báo cáo.
- Weight Two-Tower: `v4/weights/two_tower_{A,B}.pt` và `two_tower_cold_fx_{A,B}.pt`.
