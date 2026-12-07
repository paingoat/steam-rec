from __future__ import annotations

import numpy as np
from pyspark.sql import functions as F

from steam_rec.pipelines.runner import Ctx


def fit_popularity(ctx: Ctx, n_items: int, splits: tuple[str, ...] = ("train",)) -> np.ndarray:
    """Positive count per item_idx over `splits` (train only -> no leakage; train+val for refit)."""
    rows = (ctx.read(ctx.gold("interactions")).filter(F.col("split").isin(*splits))
            .groupBy("item_idx").agg(F.count("*").alias("n")).collect())
    pop = np.zeros(n_items, np.float32)
    for r in rows:
        pop[r["item_idx"]] = r["n"]
    return pop
