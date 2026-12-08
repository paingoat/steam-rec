"""Shared, Spark-free plumbing for the v3 models (EASE, iALS, CB-emb, SASRec, Two-Tower, recent popularity).

Spark exports everything once (`modeling_v3.run_export_inputs`): positives of train+val with day/order, the eval
users of each split with their mask (all history before the cut-off) and targets, and item texts. Models then run in
plain numpy / torch, and are scored with the SAME rules as `scoring._topk_rows`: masked items are -inf, items with a
non-finite score are never recommended, top-K by score. Metrics follow `evaluation.metrics` exactly (normalised
Recall, NDCG with idcg over min(K,|rel|), eligible/catalog coverage)."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlparse

import numpy as np
import pandas as pd
from scipy import sparse

try:  # torch is only on the GPU VM; everything here also works on numpy (unit tests, CPU fallback)
    import torch
except ImportError:  # pragma: no cover - depends on the machine
    torch = None


def device():
    if torch is not None and torch.cuda.is_available():
        return torch.device("cuda")
    return None


# ---------------------------------------------------------------- data
@dataclass
class EvalSet:
    users: np.ndarray                 # int32 [n]
    masks: list[np.ndarray]           # per user: item ids that can never be recommended
    targets: list[np.ndarray]         # per user: relevant items in the window

    def subset(self, n: int, seed: int = 0) -> EvalSet:
        if n >= len(self.users):
            return self
        idx = np.sort(np.random.default_rng(seed).choice(len(self.users), n, replace=False))
        return EvalSet(self.users[idx], [self.masks[i] for i in idx], [self.targets[i] for i in idx])


@dataclass
class FitData:
    """Positives of the fit window (train, or train+val for refit) in several views, built lazily."""
    inter: pd.DataFrame               # user_idx, item_idx, confidence, day, review_id
    n_users: int
    n_items: int
    cutoff_day: int                   # first day AFTER the fit window (t_val or t_test)
    _cache: dict = field(default_factory=dict, repr=False)

    @property
    def X(self) -> sparse.csr_matrix:
        """users x items, value = confidence (1 + log1p(hours)); duplicates keep the max."""
        if "X" not in self._cache:
            d = self.inter.drop_duplicates(["user_idx", "item_idx"], keep="last")
            self._cache["X"] = sparse.csr_matrix(
                (d["confidence"].to_numpy(np.float32), (d["user_idx"].to_numpy(), d["item_idx"].to_numpy())),
                shape=(self.n_users, self.n_items))
        return self._cache["X"]

    @property
    def Xb(self) -> sparse.csr_matrix:
        if "Xb" not in self._cache:
            xb = self.X.copy()
            xb.data[:] = 1.0
            self._cache["Xb"] = xb
        return self._cache["Xb"]

    def seq(self, maxlen: int) -> np.ndarray:
        """[n_users, maxlen] int32, item_idx + 1 (0 = pad), chronological (day, review_id), right-aligned:
        the most recent item is in the last column."""
        key = f"seq{maxlen}"
        if key not in self._cache:
            d = self.inter.sort_values(["user_idx", "day", "review_id"], kind="stable")
            u = d["user_idx"].to_numpy(np.int64)
            it = d["item_idx"].to_numpy(np.int64) + 1
            counts = np.bincount(u, minlength=self.n_users)
            start = np.concatenate([[0], np.cumsum(counts)[:-1]])
            pos = np.arange(len(u)) - start[u]                    # 0-based position inside the user's sequence
            from_end = counts[u] - 1 - pos                        # 0 = most recent
            keep = from_end < maxlen
            out = np.zeros((self.n_users, maxlen), np.int32)
            out[u[keep], maxlen - 1 - from_end[keep]] = it[keep]
            self._cache[key] = out
        return self._cache[key]


def lake_path(ctx, key: str) -> Path:
    return Path(urlparse(ctx.uri(key)).path)


def read_parquet(ctx, key: str) -> pd.DataFrame:
    import pyarrow.parquet as pq

    return pq.read_table(lake_path(ctx, key)).to_pandas()


def load_eval(df: pd.DataFrame) -> EvalSet:
    df = df.sort_values("user_idx")
    as_arr = lambda v: np.asarray(v if v is not None else [], np.int64)
    return EvalSet(df["user_idx"].to_numpy(np.int32), [as_arr(m) for m in df["mask"]],
                   [as_arr(t) for t in df["targets"]])


# ---------------------------------------------------------------- top-K
def topk_numpy(scores: np.ndarray, masks: list[np.ndarray], k: int) -> np.ndarray:
    """Same rule as scoring._topk_rows; returns [B, k] int32 padded with -1."""
    out = np.full((len(scores), k), -1, np.int32)
    for i, (row, m) in enumerate(zip(scores, masks, strict=True)):
        row = np.asarray(row, np.float32).copy()
        if len(m):
            row[m] = -np.inf
        kk = min(k, int(np.isfinite(row).sum()))
        if kk == 0:
            continue
        top = np.argpartition(-row, kk - 1)[:kk]
        top = top[np.argsort(-row[top], kind="stable")]
        out[i, :kk] = top
    return out


def topk_torch(scores, masks: list[np.ndarray], k: int) -> np.ndarray:
    """GPU version: masked -> -inf, non-finite never returned."""
    s = scores.float().clone()
    lens = [len(m) for m in masks]
    if sum(lens):
        rows = torch.repeat_interleave(torch.arange(len(masks), device=s.device),
                                       torch.as_tensor(lens, device=s.device))
        cols = torch.as_tensor(np.concatenate([m for m in masks if len(m)]), device=s.device)
        s[rows, cols] = -np.inf
    s = torch.nan_to_num(s, nan=-np.inf, posinf=-np.inf)
    v, i = torch.topk(s, min(k, s.shape[1]), dim=1)
    i = i.int().cpu().numpy()
    i[~torch.isfinite(v).cpu().numpy()] = -1
    if i.shape[1] < k:
        i = np.pad(i, ((0, 0), (0, k - i.shape[1])), constant_values=-1)
    return i


def topk_any(scores, masks, k: int) -> np.ndarray:
    if torch is not None and isinstance(scores, torch.Tensor):
        return topk_torch(scores, masks, k)
    return topk_numpy(np.asarray(scores), masks, k)


def recommend(score_fn, es: EvalSet, k: int, batch: int = 1024) -> np.ndarray:
    """score_fn(users: np.ndarray) -> [B, n_items] (numpy or torch). Returns [n_users, k] int32 (-1 pad)."""
    parts = []
    for s in range(0, len(es.users), batch):
        u = es.users[s:s + batch]
        parts.append(topk_any(score_fn(u), es.masks[s:s + batch], k))
    return np.concatenate(parts) if parts else np.zeros((0, k), np.int32)


# ---------------------------------------------------------------- metrics (same formulas as spark_metrics)
def metrics_np(items: np.ndarray, targets: list[np.ndarray], ks: list[int], n_items: int) -> dict:
    n = len(targets)
    out: dict = {"users": n, "targets_per_user": float(np.mean([len(t) for t in targets])) if n else 0.0}
    disc = 1.0 / np.log2(np.arange(2, max(ks) + 2))
    for k in ks:
        rec, ndcg, elig = np.zeros(n), np.zeros(n), np.zeros(n)
        for i, (row, t) in enumerate(zip(items, targets, strict=True)):
            r = row[:k]
            r = r[r >= 0]
            rel = set(t.tolist())
            hit = np.fromiter((x in rel for x in r.tolist()), bool, len(r))
            rec[i] = hit.sum() / min(k, len(rel)) if rel else 0.0
            idcg = disc[:min(k, len(rel))].sum()
            ndcg[i] = (disc[:len(r)][hit].sum() / idcg) if rel else 0.0
            elig[i] = float((row >= 0).sum() >= k)
        cat = items[:, :k]
        out[f"recall@{k}"] = float(rec.mean()) if n else 0.0
        out[f"ndcg@{k}"] = float(ndcg.mean()) if n else 0.0
        out[f"eligible_user_coverage@{k}"] = float(elig.mean()) if n else 0.0
        out[f"catalog_coverage@{k}"] = len(np.unique(cat[cat >= 0])) / max(1, n_items)
    return {k: (round(v, 6) if isinstance(v, float) else v) for k, v in out.items()}


def ndcg_quick(items: np.ndarray, targets: list[np.ndarray], k: int) -> float:
    return metrics_np(items, targets, [k], 1)[f"ndcg@{k}"]


# ---------------------------------------------------------------- torch helpers
def csr_rows_dense(m: sparse.csr_matrix, rows: np.ndarray, dev=None):
    """Dense [len(rows), n_cols] float32 batch of CSR rows, on `dev` (torch) or numpy when dev is None."""
    sub = m[rows]
    if dev is None:
        return np.asarray(sub.todense(), np.float32)
    t = torch.zeros(sub.shape, dtype=torch.float32, device=dev)
    coo = sub.tocoo()
    if coo.nnz:
        t[torch.as_tensor(coo.row, device=dev, dtype=torch.long),
          torch.as_tensor(coo.col, device=dev, dtype=torch.long)] = torch.as_tensor(coo.data, device=dev)
    return t


def gram(xb: sparse.csr_matrix, dev=None, chunk: int = 20000):
    """X^T X for a binary users x items CSR. GPU: dense chunks of users (exact counts in fp32)."""
    if dev is None:
        return np.asarray((xb.T @ xb).todense(), np.float64)
    n = xb.shape[1]
    g = torch.zeros((n, n), dtype=torch.float32, device=dev)
    for s in range(0, xb.shape[0], chunk):
        rows = np.arange(s, min(s + chunk, xb.shape[0]))
        if xb[rows].nnz == 0:
            continue
        d = csr_rows_dense(xb, rows, dev)
        g.addmm_(d.T, d)
        del d
    return g


def safe_log(msg: str, *a) -> None:
    from steam_rec.common.logging import LOG

    LOG.info(msg, *a)


def is_finite(x: float) -> bool:
    return x is not None and math.isfinite(x)
