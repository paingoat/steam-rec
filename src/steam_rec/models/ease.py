"""EASE (Steck 2019): B = I - P·diag(1/diag(P)), P = (XᵀX + λI)⁻¹, diag(B) = 0. Score = x_u · B (x binary).
One Gram matrix per fit window (GPU: dense user chunks), one inversion per λ (cached across the grid)."""

from __future__ import annotations

import numpy as np

from steam_rec.models import gpu_common as gc
from steam_rec.models.gpu_common import FitData


def weights_np(g: np.ndarray, lam: float) -> np.ndarray:
    p = np.linalg.inv(g + lam * np.eye(g.shape[0]))
    b = -p / np.diag(p)[None, :]
    np.fill_diagonal(b, 0.0)
    return b.astype(np.float32)


def weights_torch(g, lam: float):
    import torch

    # fp64 when the card has room (A100 40/80 GB): ~4 dense n x n buffers of 7.5 GB at n = 30.7k
    big = torch.cuda.get_device_properties(g.device).total_memory > 39e9
    a = g.to(torch.float64 if big else torch.float32)
    a.diagonal().add_(float(lam))
    l_ = torch.linalg.cholesky(a)
    del a
    p = torch.cholesky_inverse(l_)
    del l_
    d = p.diagonal().clone()
    p.div_(-d[None, :])
    p.fill_diagonal_(0.0)
    out = p.float()
    del p
    torch.cuda.empty_cache()
    return out


def fit(fd: FitData, params: dict, hooks=None):
    dev = gc.device()
    key = "gram_gpu" if dev is not None else "gram_np"
    if key not in fd._cache:
        fd._cache[key] = gc.gram(fd.Xb, dev)
    g = fd._cache[key]
    lam = float(params["lam"])
    if dev is None:
        b = weights_np(g, lam)
        return lambda users: np.asarray(fd.Xb[users] @ b, np.float32)
    b = weights_torch(g, lam)
    return lambda users: gc.csr_rows_dense(fd.Xb, users, dev) @ b
