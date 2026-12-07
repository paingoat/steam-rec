"""Recent-window popularity: positives in the last `days` days before the fit cut-off (train: t_val; refit:
t_test). All-time count of the same window breaks ties (scaled to < 1 so it never outranks a recent count)."""

from __future__ import annotations

import numpy as np

from steam_rec.models.gpu_common import FitData


def scores(fd: FitData, days: int) -> np.ndarray:
    it = fd.inter["item_idx"].to_numpy()
    recent = fd.inter["day"].to_numpy() >= fd.cutoff_day - int(days)
    rec = np.bincount(it[recent], minlength=fd.n_items).astype(np.float64)
    allt = np.bincount(it, minlength=fd.n_items).astype(np.float64)
    return (rec + 0.5 * allt / max(1.0, allt.max())).astype(np.float32)


def fit(fd: FitData, params: dict, hooks=None):
    s = scores(fd, int(params["days"]))
    return lambda users: np.broadcast_to(s, (len(users), fd.n_items))
