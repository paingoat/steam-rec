"""Rule-based re-ranking of a precomputed top-K after new events (not model inference). Shared by the web backend
(web/backend/rerank.py, events from Kafka steam.web.events) and the offline check streaming/rerank_eval.py.

For a list L (rank r = 1..K) and the user's recent events E (game g, liked or not):
- the games of E are removed from L (done by the caller, with backfill);
- s_g(i) = cosine between game i and a TF-IDF query of the TOP_TAGS first tags of g (the CB tag matrix of the
  bundle, same as cold-start by tags): the first Steam tags are the most voted, so "FPS, Shooter" counts and the
  long tail of shared tags ("Singleplayer", "Atmospheric") does not;
- s(i) = max over liked g of s_g(i) − mean of that over L (only what is MORE similar than the list moves);
  disliked games give the same term with a minus sign;
- score(i) = 1 / (60 + r_i) + λ · s(i), sorted descending. Ranks 1 and 20 differ by 0.0039 in the first term, so with
  λ = 0.01 a game 0.3 more similar than the list can climb most of the list."""

from __future__ import annotations

import numpy as np

TOP_TAGS = 5
LAMBDA = 0.01


class TagSim:
    """s_g over the whole catalog, cached per game (rows = item_idx). demo: serving.bundle.ServingDemo."""

    def __init__(self, demo, top_tags: int = TOP_TAGS):
        self.demo, self.top_tags = demo, top_tags
        self._cache: dict[int, np.ndarray | None] = {}

    def vector(self, app_id: int) -> np.ndarray | None:
        if app_id not in self._cache:
            g = self.demo.games
            tags = g.at[app_id, "tags"] if app_id in g.index else None
            tags = [str(t) for t in tags[: self.top_tags]] if tags is not None and len(tags) else []
            v = self.demo.tag_scores(tags)[0] if tags and hasattr(self.demo, "tag_scores") else None
            if len(self._cache) > 50_000:
                self._cache.clear()
            self._cache[app_id] = v
        return self._cache[app_id]

    def matrix(self, items: list[int], games: list[int]) -> np.ndarray:
        """[len(items), len(games)] similarities; 0 for games without tags or items outside the catalog."""
        out = np.zeros((len(items), len(games)), np.float32)
        if not items or not games:
            return out
        idx = self.demo.games["item_idx"].reindex(items).to_numpy()
        ok = ~np.isnan(idx)
        rows = idx[ok].astype(np.int64)
        for j, g in enumerate(games):
            v = self.vector(int(g))
            if v is not None:
                out[ok, j] = v[rows]
        return out


def boosts(sim: TagSim, items: list[int], liked: list[int], disliked: list[int], lam: float = LAMBDA) -> np.ndarray:
    b = np.zeros(len(items), np.float32)
    for games, sign in ((liked, 1.0), (disliked, -1.0)):
        if games and items:
            s = sim.matrix(items, games).max(axis=1)
            b += sign * lam * (s - s.mean())
    return b


def order(ranks: np.ndarray, b: np.ndarray) -> np.ndarray:
    """Positions of the items in their new order (stable: ties keep the precomputed order)."""
    return np.argsort(-(1.0 / (60.0 + np.asarray(ranks, np.float64)) + b), kind="stable")
