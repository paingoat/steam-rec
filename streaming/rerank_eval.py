"""Offline check of the rule-based re-ranking (web/backend/rerank.py) on the Kafka replay, without Kafka.

    uv run python -m streaming.rerank_eval [--model h1] [--lam 0.004] [--k 10]

For every positive review e of a user who has a top-20 (same events as the hit-rate of docs/streaming-kafka.md),
the user's earlier reviews in the replay (strictly earlier date) are the "events" the web would have seen. The frozen
list is the precomputed top-20; the re-ranked list drops the games of those events and re-orders the rest by
1/(60 + rank) ± λ·cos_tag (rerank.apply). Hit@k = game of e in the first k of the list. Reported per model: hit@k of
both lists and how many events had history to re-rank with. The frozen hit@20 equals the reference hit-rate.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from scipy import sparse

SERVING = Path("data/serving/v4.1")
REPLAY = Path("data/replay/replay_test.parquet")


def load(serving: Path, model: str):
    top = pq.read_table(serving / f"topk/{model}.parquet", columns=["user_id", "app_id", "rank"]).to_pandas()
    top = top.sort_values(["user_id", "rank"])
    lists = {u: g["app_id"].to_numpy() for u, g in top.groupby("user_id", sort=False)}
    cat = pq.read_table(serving / "catalog.parquet", columns=["app_id", "item_idx"]).to_pandas()
    row = dict(zip(cat["app_id"].astype(int), cat["item_idx"].astype(int), strict=True))
    x = sparse.load_npz(serving / "cb_x_tag.npz").tocsr()
    return lists, row, x


def evaluate(lists: dict, row: dict, x: sparse.csr_matrix, replay: pd.DataFrame, lam: float, k: int) -> dict:
    rv = replay[replay["user_id"].isin(lists.keys())].sort_values(["user_id", "date"], kind="stable")
    n = h_frozen = h_rerank = h20 = with_hist = 0
    for u, g in rv.groupby("user_id", sort=False):
        lst = lists[u]
        rows_l = np.array([row.get(int(a), -1) for a in lst])
        xl = x[np.maximum(rows_l, 0)]
        dates, apps, pos = g["date"].to_numpy(), g["app_id"].to_numpy(), g["is_recommended"].to_numpy()
        for i in np.flatnonzero(pos):
            target = int(apps[i])
            n += 1
            h20 += target in lst
            h_frozen += target in lst[:k]
            prev = dates < dates[i]
            if not prev.any():
                h_rerank += target in lst[:k]
                continue
            with_hist += 1
            played = set(apps[prev].tolist())
            keep = np.array([a not in played for a in lst])
            score = 1.0 / (60 + np.arange(1, len(lst) + 1))
            for sign in (1, -1):
                ev = [row.get(int(a), -1) for a in apps[prev][pos[prev] == (sign == 1)]]
                ev = [r for r in ev if r >= 0]
                if ev:
                    sim = np.asarray((xl @ x[ev].T).todense()).max(axis=1)
                    sim[rows_l < 0] = 0.0
                    score = score + sign * lam * sim
            order = [j for j in np.argsort(-score, kind="stable") if keep[j]]
            h_rerank += target in set(lst[order[:k]].tolist())
    return {"events": n, "events_with_history": with_hist, f"hit@{k}_frozen": round(h_frozen / max(n, 1), 6),
            f"hit@{k}_rerank": round(h_rerank / max(n, 1), 6), "hit@20_frozen": round(h20 / max(n, 1), 6)}


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--serving", type=Path, default=SERVING)
    ap.add_argument("--replay", type=Path, default=REPLAY)
    ap.add_argument("--model", action="append", help="system(s) to check (default: h1)")
    ap.add_argument("--lam", type=float, default=0.004)
    ap.add_argument("--k", type=int, default=10)
    a = ap.parse_args(argv)
    replay = pq.read_table(a.replay, columns=["user_id", "app_id", "is_recommended", "date"]).to_pandas()
    out = {}
    for m in a.model or ["h1"]:
        lists, row, x = load(a.serving, m)
        out[m] = evaluate(lists, row, x, replay, a.lam, a.k)
        print(m, json.dumps(out[m]), flush=True)
    json.dump({"lambda": a.lam, "k": a.k, "models": out}, sys.stdout, indent=2)
    print()


if __name__ == "__main__":
    main()
