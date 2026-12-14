// Số liệu chép nguyên từ report của repo (không tự tính lại):
// - RUN: reports/benchmark_v4.md, tóm tắt reports/v4-tom-tat.md (run 20261207T160150Z-1aed5df-v3full)
// - bảng model / số liệu: GET /api/models (manifest serving bundle v4.1, scripts/demo/fetch_serving.py)
// - DATASET: reports/eda.md, reports/eda_time_split.md
// Khi có run mới thì cập nhật file này cho khớp report.

export const RUN = {
  id: "20261207T160150Z-1aed5df-v3full",
  hardware: "Spark ETL on Colab CPU high-mem · SASRec / EASE / Two-Tower on a Colab A100",
  evalUsers: 100_000,
  split: "train < 2022-09-01 ≤ validation < 2022-11-01 ≤ test (ends 2022-12-31) · protocol B: refit on train+val",
};

export const DATASET = [
  { label: "Reviews", value: "41.2M", note: "Kaggle Game Recommendations on Steam v28" },
  { label: "Users", value: "14.3M", note: "13.78M with at least one review" },
  { label: "Games", value: "50.9k", note: "99.2% with tags after enrichment (HF + SteamSpy)" },
  { label: "Train after k-core 3/5", value: "3.00M × 30.7k", note: "users × games, 21.4M positive reviews before 2022-09-01" },
];

export const PIPELINE = [
  { step: "Kaggle v28", detail: "raw CSV/JSON" },
  { step: "Bronze", detail: "immutable + SHA-256 manifest" },
  { step: "Metadata", detail: "HF dataset + SteamSpy tags" },
  { step: "Silver", detail: "clean, dedup, DQ report" },
  { step: "Gold", detail: "global time split, k-core on train" },
  { step: "Models", detail: "SASRec · EASE (GPU) + Spark baselines" },
  { step: "Hybrid", detail: "H1 = weighted RRF + new-hot slot" },
  { step: "Top-20", detail: "precomputed per user, frozen 2022-11-01" },
  { step: "Kafka replay", detail: "online hit-rate, Spark Streaming" },
  { step: "This website", detail: "FastAPI + Next.js" },
];

// Model và bảng kết quả không còn chép tay ở đây: About đọc GET /api/models (manifest của serving bundle v4.1:
// offline_test_B = ndcg@20 warm/full/cold, protocol B, khớp reports/benchmark_v4.md; hit_rate = reference_hit_rate
// của Kafka replay). Riêng CB theo tag (Similar Titles, Browse) không phải một hệ top-K nên giữ mô tả ở đây.
export const CONTENT_TAGS = {
  name: "Content-based (TF-IDF tags)",
  how: "Cosine between the chosen tags/genres and each game's TF-IDF tag vector over the extended catalog (new games included), with a light popularity prior. Content models stay weak on cold games, so they serve only new users and similar games.",
  usedIn: "Similar Titles, Browse by Tags / Genres",
};

export const NOTES = [
  "One global time split for everyone: models learn only from reviews before 2022-09-01, are tuned on Sep–Oct 2022 and tested once on Nov–Dec 2022 (the Autumn and Winter sales). Protocol B refits the chosen configs on train + validation before the test.",
  "Three test views: warm (the 100k evaluation users, targets in the CF index), full (100k users, all targets) and cold (86,345 users, only targets outside the index). 16% of test targets are new releases (first review ≤ 90 days before the cut-off), most of them outside the index. Collaborative models score 0 on cold, so putting cold games back costs every CF model about 15%.",
  "H1 beats SASRec by +0.0022 full ndcg@20 [95% CI +0.0017; +0.0028] (paired bootstrap, 1000 replicates over users). Five content models (TF-IDF, MiniLM kNN, three Two-Tower variants) reach at most 0.012 on cold, while simply counting new hot games reaches 0.347.",
  "The new-release slot adds +0.0110 full ndcg@20 on test, but validation does not confirm it: the gain depends on how long the CF index stays frozen (2 months in this test). Hence option C: H1 by default, the slot behind a flag.",
  "Online check: replaying the test reviews through Kafka against the frozen top-20 keeps the offline order H1 > SASRec > EASE. The new-release slot leads (+17% over H1), but its edge fades from week to week because its list is frozen too.",
  "The Spark baselines of v2 (ALS, CB TF-IDF, all-time popularity) are re-run on the same protocol B, users and catalog (legacy rows): they can only recommend games of the CF index, so their cold score is 0.",
];
