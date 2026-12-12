// Số liệu chép nguyên từ report của repo (không tự tính lại):
// - RUN, METRICS (test, protocol B: refit train+val, ndcg@20 theo view warm/full/cold): reports/benchmark_v4.md,
//   tóm tắt reports/v4-tom-tat.md (run 20261207T160150Z-1aed5df-v3full)
// - hit-rate online: docs/streaming-kafka.md mục 4 = stream_manifest.json["reference_hit_rate"] (fetch_stream.py)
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

export const MODELS = [
  {
    key: "h1",
    name: "H1 · SASRec + EASE (default)",
    how: "Weighted reciprocal-rank fusion of the SASRec and EASE top lists (weights 1.0 and 0.25). Chosen on validation; slightly but significantly better than SASRec alone in every view.",
    usedIn: "Discovery Feed (default tab)",
  },
  {
    key: "h1_new_hot",
    name: "H1 + new-release slot",
    how: "H1 with its last slot (rank 20) given to the most-reviewed new release of the last 30 days that the user has not seen. Gives collaborative filtering a way to reach games released after the index was built. Option C: behind a flag.",
    usedIn: "Discovery Feed (H1 + new-hot tab)",
  },
  {
    key: "sasrec",
    name: "SASRec",
    how: "Self-attentive sequential model over each user's ordered positive reviews (d = 128, early stopping on validation). Best single model.",
    usedIn: "Discovery Feed, and inside H1",
  },
  {
    key: "ease",
    name: "EASE",
    how: "Closed-form item-item linear autoencoder on the user × game matrix (λ = 300). Adds item-to-item signal that SASRec misses.",
    usedIn: "Discovery Feed, and inside H1",
  },
  {
    key: "pop_recent_ext",
    name: "Popular in the last 30 days",
    how: "Positive reviews in the last 30 days over the extended catalog (new games included), masking what the user already reviewed.",
    usedIn: "Discovery Feed, backfill",
  },
  {
    key: "cb",
    name: "Content-based (TF-IDF tags)",
    how: "Cosine between the chosen tags/genres and each game's TF-IDF tag vector, with a light popularity prior. Content models stay weak on cold games (cold ndcg@20 ≤ 0.012), so they serve only new users and similar games.",
    usedIn: "Similar Titles, Browse by Tags / Genres",
  },
];

// Test, protocol B, 100k user, ndcg@20 theo view (reports/benchmark_v4.md); Δ full so với SASRec (paired bootstrap);
// hitRate = hit-rate online khi phát lại 153,695 review tích cực của giai đoạn test qua Kafka (docs/streaming-kafka.md)
export const METRICS = [
  { model: "H1 (default)", warm: 0.1004, full: 0.0855, cold: 0.0, recall20: 0.1884, delta: "+0.0022", hitRate: 0.1692 },
  { model: "H1 + new-hot", warm: 0.0986, full: 0.0943, cold: 0.064, recall20: 0.2258, delta: "+0.0110", hitRate: 0.1974 },
  { model: "SASRec", warm: 0.0978, full: 0.0833, cold: 0.0, recall20: 0.1853, delta: "—", hitRate: 0.1638 },
  { model: "EASE", warm: 0.0703, full: 0.0601, cold: 0.0, recall20: 0.1341, delta: "-0.0232", hitRate: 0.1269 },
  { model: "Popular 30 days", warm: 0.0331, full: 0.0842, cold: 0.3471, recall20: 0.1448, delta: "+0.0009", hitRate: 0.1165 },
];

export const NOTES = [
  "One global time split for everyone: models learn only from reviews before 2022-09-01, are tuned on Sep–Oct 2022 and tested once on Nov–Dec 2022 (the Autumn and Winter sales). Protocol B refits the chosen configs on train + validation before the test.",
  "Three test views: warm (the 100k evaluation users, targets in the CF index), full (100k users, all targets) and cold (86,345 users, only targets outside the index). 16% of test targets are new releases (first review ≤ 90 days before the cut-off), most of them outside the index. Collaborative models score 0 on cold, so putting cold games back costs every CF model about 15%.",
  "H1 beats SASRec by +0.0022 full ndcg@20 [95% CI +0.0017; +0.0028] (paired bootstrap, 1000 replicates over users). Five content models (TF-IDF, MiniLM kNN, three Two-Tower variants) reach at most 0.012 on cold, while simply counting new hot games reaches 0.347.",
  "The new-release slot adds +0.0110 full ndcg@20 on test, but validation does not confirm it: the gain depends on how long the CF index stays frozen (2 months in this test). Hence option C: H1 by default, the slot behind a flag.",
  "Online check: replaying the test reviews through Kafka against the frozen top-20 keeps the offline order H1 > SASRec > EASE. The new-release slot leads (+17% over H1), but its edge fades from week to week because its list is frozen too.",
  "Spark baselines from earlier runs (v2/v3): ALS test ndcg@20 0.0581, popularity 0.0237, CB TF-IDF 0.0205 (warm view, protocol B, reports/benchmark_v3.md).",
];
