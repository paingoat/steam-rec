"""Offline check of the rule-based re-ranking (steam_rec.serving.rerank, used by the web) on the Kafka replay.

    uv run python -m streaming.rerank_eval [--model h1] [--lam 0.01] [--k 10]

For every positive review e of a user who has a top-20 (same events as the hit-rate of docs/streaming-kafka.md),
the user's earlier reviews in the replay (strictly earlier date) are the "events" the web would have seen. The frozen
list is the precomputed top-20; the re-ranked list drops the games of those events and re-orders the rest with the
web rule. Hit@k = game of e in the first k of the list. The frozen hit@20 equals the reference hit-rate.
Several --lam values can be given (one pass per value)."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from steam_rec.serving import rerank as rule

SERVING = Path("data/serving/v4.1")
REPLAY = Path("data/replay/replay_test.parquet")


def evaluate(lists: dict, sim, replay: pd.DataFrame, lams: list[float], k: int) -> dict:
    rv = replay[replay["user_id"].isin(lists.keys())].sort_values(["user_id", "date"], kind="stable")
    n = h_frozen = h20 = with_hist = 0
    h_rerank = dict.fromkeys(lams, 0)
    for u, g in rv.groupby("user_id", sort=False):
        lst = lists[u]
        dates, apps, pos = g["date"].to_numpy(), g["app_id"].to_numpy(), g["is_recommended"].to_numpy()
        for i in np.flatnonzero(pos):
            target = int(apps[i])
            n += 1
            h20 += target in lst
            h_frozen += target in lst[:k]
            prev = dates < dates[i]
            if not prev.any():
                for lam in lams:
                    h_rerank[lam] += target in lst[:k]
                continue
            with_hist += 1
            played = set(apps[prev].tolist())
            keep = [a for a in lst if a not in played]
            liked = list(dict.fromkeys(int(a) for a in apps[prev][pos[prev]]))
            disliked = list(dict.fromkeys(int(a) for a in apps[prev][~pos[prev]]))
            ranks = np.array([j + 1 for j, a in enumerate(lst) if a not in played])
            for lam in lams:
                b = rule.boosts(sim, keep, liked, disliked, lam)
                top = [keep[j] for j in rule.order(ranks, b)[:k]]
                h_rerank[lam] += target in top
    return {"events": n, "events_with_history": with_hist, "hit@20_frozen": round(h20 / max(n, 1), 6),
            f"hit@{k}_frozen": round(h_frozen / max(n, 1), 6),
            **{f"hit@{k}_rerank_lam{lam:g}": round(h / max(n, 1), 6) for lam, h in h_rerank.items()}}


def main(argv: list[str] | None = None) -> None:
    from steam_rec.serving.bundle import ServingDemo

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--serving", type=Path, default=SERVING)
    ap.add_argument("--replay", type=Path, default=REPLAY)
    ap.add_argument("--model", action="append", help="system(s) to check (default: h1)")
    ap.add_argument("--lam", type=float, action="append", help=f"λ (default {rule.LAMBDA})")
    ap.add_argument("--k", type=int, default=10)
    a = ap.parse_args(argv)
    demo = ServingDemo(a.serving, k=20)
    sim = rule.TagSim(demo)
    replay = pq.read_table(a.replay, columns=["user_id", "app_id", "is_recommended", "date"]).to_pandas()
    out = {}
    for m in a.model or ["h1"]:
        mat, users = demo.bundle.topk(m), demo.bundle.users
        lists = {int(u): [int(x) for x in row if x >= 0] for u, row in zip(users, mat, strict=True)}
        out[m] = evaluate(lists, sim, replay, a.lam or [rule.LAMBDA], a.k)
        print(m, json.dumps(out[m]), flush=True)
    json.dump({"k": a.k, "top_tags": rule.TOP_TAGS, "models": out}, sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
