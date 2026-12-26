"""Tính lại hit-rate của mọi hệ từ file review gốc và top-20 trong serving bundle, không cần Kafka hay Spark.

    uv run python scripts/demo/recompute_hit_rate.py     # cần dữ liệu của scripts/demo/fetch_serving.py

Hit = review tích cực sau 01/11/2022 có game nằm trong top-20 của người viết. Kết quả được so với
manifest.json["reference_hit_rate"]; lệch dù chỉ một hit thì exit 1.
"""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq

DATA = Path(__file__).resolve().parents[2] / "data"
BUNDLE = DATA / "serving" / "v4.1"


def main() -> None:
    ref = json.loads((BUNDLE / "manifest.json").read_text(encoding="utf-8"))["reference_hit_rate"]["models"]
    reviews = pq.read_table(DATA / "replay" / "replay_test.parquet", columns=["user_id", "app_id", "is_recommended"])
    reviews = reviews.filter(reviews["is_recommended"]).select(["user_id", "app_id"])
    users = pq.read_table(BUNDLE / "users.parquet", columns=["user_id"])
    reviews = reviews.join(users, "user_id", join_type="inner")
    n, bad = reviews.num_rows, []
    for m, want in ref.items():
        top = pq.read_table(BUNDLE / "topk" / f"{m}.parquet", columns=["user_id", "app_id"])
        hits = reviews.join(top, ["user_id", "app_id"], join_type="inner").num_rows
        ok = (hits, n) == (want["hits"], want["covered_positive_rows"])
        print(f"{m:<18} {hits:>6,} / {n:,} = {hits / n:.4f}  {'ok' if ok else 'MISMATCH'}")
        if not ok:
            bad.append(m)
    if bad:
        raise SystemExit(f"mismatch: {bad}")
    print(f"OK: {len(ref)} systems match the manifest")


if __name__ == "__main__":
    main()
