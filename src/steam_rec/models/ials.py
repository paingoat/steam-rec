"""iALS with the `implicit` library (GPU when its CUDA extension loads, else multithreaded CPU).
Input = confidence 1+log1p(hours) (same as Spark ALS); implicit scales it by alpha."""

from __future__ import annotations

import os

import numpy as np

from steam_rec.models import gpu_common as gc
from steam_rec.models.gpu_common import FitData


def fit(fd: FitData, params: dict, hooks=None):
    import implicit
    from implicit.als import AlternatingLeastSquares

    use_gpu = bool(implicit.gpu.HAS_CUDA) and os.environ.get("STEAM_REC_IALS_CPU") != "1"
    m = AlternatingLeastSquares(factors=int(params["factors"]), regularization=float(params["reg"]),
                                alpha=float(params["alpha"]), iterations=int(params["iterations"]),
                                use_gpu=use_gpu, random_state=42, calculate_training_loss=False)
    m.fit(fd.X, show_progress=False)
    if use_gpu:
        m = m.to_cpu()
    u = np.asarray(m.user_factors, np.float32)
    v = np.asarray(m.item_factors, np.float32)
    if hooks is not None:
        hooks["extra"] = {"gpu": use_gpu}
    dev = gc.device()
    if dev is None:
        return lambda users: u[users] @ v.T
    import torch

    ut, vt = torch.as_tensor(u, device=dev), torch.as_tensor(v, device=dev)
    return lambda users: ut[torch.as_tensor(users, device=dev, dtype=torch.long)] @ vt.T
