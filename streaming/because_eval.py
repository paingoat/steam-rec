"""Offline check of the "Because you played X" rows on the Kafka replay (no Kafka needed).

    uv run python -m streaming.because_eval [--k 12]

Same events as the reference hit-rate (positive replay reviews of the bundle's 100k users, docs/streaming-kafka.md
section 4). For each row kind (most played X, latest positive X) and for their union, hit-rate = share of those
reviews whose game is in the row; Fusion's (h1) top-20 is reported next to it, together with the share of row hits that
Fusion does not already contain (what the rows add)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pyarrow.parquet as pq

SERVING = Path("data/serving/v4.1")
REPLAY = Path("data/replay/replay_test.parquet")


def main(argv: list[str] | None = None) -> None:
    from steam_rec.serving.bundle import ServingDemo

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--serving", type=Path, default=SERVING)
    ap.add_argument("--replay", type=Path, default=REPLAY)
    ap.add_argument("--k", type=int, default=12)
    a = ap.parse_args(argv)
    demo = ServingDemo(a.serving, k=20)
    rp = pq.read_table(a.replay, columns=["user_id", "app_id", "is_recommended"]).to_pandas()
    rp = rp[rp["is_recommended"] & rp["user_id"].isin(demo.known)]
    targets = rp.groupby("user_id")["app_id"].apply(list).to_dict()
    kinds = ("most_played", "recent_positive", "union")
    hits = dict.fromkeys(kinds, 0)
    extra = dict.fromkeys(kinds, 0)
    h1_hits, n_events, with_rows = 0, 0, 0
    for u, tg in targets.items():
        rows = {r["kind"]: {i["app_id"] for i in r["items"]} for r in demo.because(u, k=a.k)["rows"]}
        rows["union"] = set().union(*rows.values()) if rows else set()
        h1 = set(demo.bundle.list_for(u, "h1"))
        with_rows += bool(rows["union"])
        for t in tg:
            n_events += 1
            h1_hits += t in h1
            for kd in kinds:
                if t in rows.get(kd, ()):
                    hits[kd] += 1
                    extra[kd] += t not in h1
    out = {"k": a.k, "events": n_events, "users": len(targets), "users_with_rows": with_rows,
           "h1_top20_hit_rate": round(h1_hits / n_events, 6),
           **{f"{kd}_hit_rate": round(hits[kd] / n_events, 6) for kd in kinds},
           **{f"{kd}_hits_not_in_h1": extra[kd] for kd in kinds}}
    json.dump(out, sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
