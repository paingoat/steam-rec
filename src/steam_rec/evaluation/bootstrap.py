"""Per-user metrics and bootstrap confidence intervals (v4).

Per-user Recall@K / NDCG@K use exactly the formulas of `evaluation.metrics` (normalised recall over min(K,|rel|),
idcg over min(K,|rel|)), so their mean equals `gpu_common.metrics_np`. CIs: Poisson bootstrap over users
(each user weighted by Poisson(1) per replicate, B replicates, percentile interval); paired differences use the
same weights for both systems, so the per-user correlation is kept."""

from __future__ import annotations

import numpy as np


def per_user(items: np.ndarray, targets: list[np.ndarray], k: int) -> dict[str, np.ndarray]:
    n = len(targets)
    disc = 1.0 / np.log2(np.arange(2, k + 2))
    rec, ndcg = np.zeros(n), np.zeros(n)
    for i, (row, t) in enumerate(zip(items, targets, strict=True)):
        if len(t) == 0:
            continue
        r = np.asarray(row[:k])
        hit = np.isin(r, t) & (r >= 0)
        m = min(k, len(t))
        rec[i] = hit.sum() / m
        ndcg[i] = disc[:len(r)][hit].sum() / disc[:m].sum()
    return {f"recall@{k}": rec, f"ndcg@{k}": ndcg}


def weights(n: int, n_boot: int = 1000, seed: int = 0) -> np.ndarray:
    return np.random.default_rng(seed).poisson(1.0, (n_boot, n)).astype(np.float32)


def ci(values: np.ndarray, w: np.ndarray, alpha: float = 0.05) -> dict:
    """values [n] (or [n, S]); w [B, n]. Returns mean and percentile CI of the bootstrap means."""
    v = np.asarray(values, np.float32)
    bm = (w @ v) / np.maximum(w.sum(1), 1.0).reshape(-1, *([1] * (v.ndim - 1)))
    lo, hi = np.percentile(bm, [100 * alpha / 2, 100 * (1 - alpha / 2)], axis=0)
    return {"mean": np.round(v.mean(0), 6).tolist(), "lo": np.round(lo, 6).tolist(), "hi": np.round(hi, 6).tolist()}


def paired(a: np.ndarray, b: np.ndarray, w: np.ndarray, alpha: float = 0.05) -> dict:
    """mean(a - b) with its CI and the share of replicates where a <= b (one-sided bootstrap p-value)."""
    d = np.asarray(a, np.float32) - np.asarray(b, np.float32)
    bm = (w @ d) / np.maximum(w.sum(1), 1.0)
    lo, hi = np.percentile(bm, [100 * alpha / 2, 100 * (1 - alpha / 2)])
    return {"diff": round(float(d.mean()), 6), "lo": round(float(lo), 6), "hi": round(float(hi), 6),
            "p_le0": round(float((bm <= 0).mean()), 4)}


def fmt(c: dict) -> str:
    return f"{c['mean']:.4f} [{c['lo']:.4f}, {c['hi']:.4f}]"
