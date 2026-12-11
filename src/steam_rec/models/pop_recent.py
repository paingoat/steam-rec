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


def scores_ext(daily, cutoff_day: int, days: int, n_ext: int) -> np.ndarray:
    """v4: same rule over the extended item space from daily positive counts of ALL users (item_idx, day, n),
    restricted to days before the cut-off (so cold items that became popular recently are ranked too)."""
    d = daily[daily["day"] < cutoff_day]
    it, n = d["item_idx"].to_numpy(), d["n"].to_numpy(np.float64)
    recent = d["day"].to_numpy() >= cutoff_day - int(days)
    rec = np.bincount(it[recent], weights=n[recent], minlength=n_ext)
    allt = np.bincount(it, weights=n, minlength=n_ext)
    return (rec + 0.5 * allt / max(1.0, allt.max())).astype(np.float32)


def fit_ext(fd: FitData, params: dict, hooks: dict):
    s = scores_ext(hooks["daily"], fd.cutoff_day, int(params["days"]), int(hooks["n_ext"]))
    return lambda users: np.broadcast_to(s, (len(users), len(s)))
