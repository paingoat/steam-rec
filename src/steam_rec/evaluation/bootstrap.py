"""Per-user metrics and bootstrap confidence intervals (v4).

Per-user Recall@K / NDCG@K use exactly the formulas of `evaluation.metrics` (normalised recall over min(K,|rel|),
idcg over min(K,|rel|)), so their mean equals `gpu_common.metrics_np`. CIs: Poisson bootstrap over users
(each user weighted by Poisson(1) per replicate, B replicates, percentile interval); paired differences use the
same weights for both systems, so the per-user correlation is kept."""

from __future__ import annotations

import numpy as np


def per_user(items: np.ndarray, targets: list[np.ndarray], k: int) -> dict[str, np.ndarray]:
    return per_user_multi(items, targets, (k,))


def per_user_multi(items: np.ndarray, targets: list[np.ndarray], ks=(10, 20)) -> dict[str, np.ndarray]:
    """Vectorised: one np.isin over (row, item) keys for all cut-offs. Users without targets score 0."""
    n = len(targets)
    kmax = max(ks)
    it = np.asarray(items)[:, :kmax].astype(np.int64).reshape(n, -1)
    lens = np.fromiter((len(t) for t in targets), np.int64, n)
    out: dict[str, np.ndarray] = {}
    if n == 0:
        return {f"{m}@{k}": np.zeros(0) for k in ks for m in ("recall", "ndcg")}
    tg = np.concatenate([np.asarray(t, np.int64).ravel() for t in targets] + [np.zeros(0, np.int64)])
    span = int(max(it.max(initial=0), tg.max(initial=0))) + 2
    rows = np.arange(n, dtype=np.int64)
    hit = np.isin(rows[:, None] * span + it, np.repeat(rows, lens) * span + tg) & (it >= 0)
    for k in ks:
        h = hit[:, :k]
        disc = 1.0 / np.log2(np.arange(2, h.shape[1] + 2))
        m = np.minimum(k, lens)
        idcg = np.concatenate([[1.0], np.cumsum(1.0 / np.log2(np.arange(2, k + 2)))])[m]
        has = lens > 0
        out[f"recall@{k}"] = np.where(has, h.sum(1) / np.maximum(m, 1), 0.0)
        out[f"ndcg@{k}"] = np.where(has, (h * disc).sum(1) / idcg, 0.0)
    return out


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
