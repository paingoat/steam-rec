"""Serving bundle v4.1 (scripts/demo/fetch_serving.py -> data/serving/v4.1/): one snapshot, one user set, one
extended catalog and a registry of systems (manifest.json), shared by the web demo, the CLI demo and Kafka.

`ServingBundle` keeps only the manifest, the user index, the catalog and the CB tag matrix in memory. A system's
top-K is read on first use into a dense int32 matrix [n_users, K] of app_ids (−1 = empty), about 8 MB for 100k users,
and kept in a small LRU (STEAM_REC_TOPK_CACHE, default 6 systems), so memory does not grow with the registry.

`ServingDemo` has the API of serving.demo.Demo (for_user, for_new_user, games, known, models, ...) over the bundle."""

from __future__ import annotations

import json
import os
import threading
from collections import OrderedDict
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from steam_rec.common.config import REPO_ROOT

SERVING_DIR = REPO_ROOT / "data" / "serving" / "v4.1"
BACKFILL = "pop_recent_ext"


class ServingBundle:
    def __init__(self, root: Path | str = SERVING_DIR, cache_size: int | None = None):
        self.root = Path(root)
        self.manifest = json.loads((self.root / "manifest.json").read_text(encoding="utf-8"))
        m = self.manifest["models"]
        self.models = sorted(m, key=lambda x: (not m[x].get("default"), m[x].get("order", 0)))
        self.default_model = self.manifest.get("default_model") or self.models[0]
        self.run_id, self.version, self.k = self.manifest["run_id"], self.manifest["version"], int(self.manifest["k"])
        self.users = np.sort(pq.read_table(self.root / "users.parquet").column("user_id").to_numpy().astype(np.int64))
        cat = pq.read_table(self.root / "catalog.parquet").to_pandas().sort_values("item_idx")
        pop = pq.read_table(self.root / "popularity.parquet").to_pandas().set_index("app_id")
        cat = cat.join(pop, on="app_id")
        self.item_app = cat["app_id"].to_numpy(np.int64)          # item_idx -> app_id (rows of the CB matrix)
        self.games = cat.set_index("app_id")
        from scipy import sparse

        self.x_tag = sparse.load_npz(self.root / "cb_x_tag.npz").tocsr()
        self.tag_idf = np.load(self.root / "cb_tag_idf.npy")
        vocab = json.loads((self.root / "cb_tag_vocab.json").read_text(encoding="utf-8"))
        self.tag_vocab = {t: i for i, t in enumerate(vocab)}
        self.cache_size = cache_size or int(os.environ.get("STEAM_REC_TOPK_CACHE", "6"))
        self._cache: OrderedDict[str, np.ndarray] = OrderedDict()
        self._lock = threading.Lock()
        self.loads = 0   # number of model files read (tests, monitoring)

    def info(self, model: str) -> dict:
        return self.manifest["models"][model]

    def has_user(self, user_id: int) -> bool:
        i = np.searchsorted(self.users, user_id)
        return bool(i < len(self.users) and self.users[i] == user_id)

    def _read(self, model: str) -> np.ndarray:
        t = pq.read_table(self.root / self.info(model)["file"], columns=["user_id", "app_id", "rank"])
        u = t.column("user_id").to_numpy()
        rows = np.searchsorted(self.users, u)
        if (rows >= len(self.users)).any() or (self.users[np.minimum(rows, len(self.users) - 1)] != u).any():
            raise ValueError(f"{model}: user outside users.parquet")
        out = np.full((len(self.users), self.k), -1, np.int32)
        out[rows, t.column("rank").to_numpy().astype(np.int64) - 1] = t.column("app_id").to_numpy()
        return out

    def topk(self, model: str) -> np.ndarray:
        if model not in self.manifest["models"]:
            raise ValueError(f"unknown model {model!r}; available: {', '.join(self.models)}")
        with self._lock:
            if model in self._cache:
                self._cache.move_to_end(model)
                return self._cache[model]
            mat = self._read(model)
            self.loads += 1
            self._cache[model] = mat
            while len(self._cache) > self.cache_size:
                self._cache.popitem(last=False)
            return mat

    def cached(self) -> list[str]:
        return list(self._cache)

    def list_for(self, user_id: int, model: str) -> list[int]:
        """The user's precomputed top-K (app_ids, rank order); [] when the user has none."""
        i = np.searchsorted(self.users, user_id)
        if i >= len(self.users) or self.users[i] != user_id:
            return []
        row = self.topk(model)[i]
        return [int(a) for a in row if a >= 0]


class ServingDemo:
    """Demo over the serving bundle: precomputed lists for the bundle's users, popularity (last 30 days, extended
    catalog) for the others, CB tags over the extended catalog for new users and similar games."""

    def __init__(self, root: Path | str = SERVING_DIR, k: int = 10, cache_size: int | None = None):
        self.bundle = b = ServingBundle(root, cache_size)
        self.k = k
        self.models, self.default_model, self.legacy_models = list(b.models), b.default_model, []
        self.run_id = self.stream_run_id = b.run_id
        self.version = b.version
        g = b.games
        # pop = all-time positives before the cut-off (search ranking); pop_30d = fallback ranking
        self.games = g.assign(pop=g["pop_all"].fillna(0.0).astype(np.float32))
        self.tag_vocab = b.tag_vocab
        self.known = set(b.users.tolist())
        self._pop_order = g["pop_30d"].fillna(0.0).sort_values(ascending=False, kind="stable").index.to_numpy()

    # -------------------------------------------------------------- rows
    def _rows(self, app_ids: list[int], sources: list[str], scores: list[float | None] | None = None) -> list[dict]:
        out = []
        scores = scores or [None] * len(app_ids)
        for rank, (a, src, s) in enumerate(zip(app_ids, sources, scores, strict=True), 1):
            g = self.games.loc[a]
            out.append({"rank": rank, "app_id": int(a), "title": g.title,
                        "score": None if s is None else round(float(s), 4), "rating": g.rating,
                        "tags": list(g.tags[:5]) if g.tags is not None else [], "source": src,
                        "indexed": bool(g.indexed)})
        return out

    def popular(self, exclude=frozenset()) -> list[tuple[int, float]]:
        excl = {int(a) for a in exclude}
        out = []
        for a in self._pop_order:
            if int(a) not in excl:
                out.append((int(a), float(self.games.at[a, "pop_30d"])))
                if len(out) == self.k:
                    break
        return out

    def stream_list(self, user_id: int, model: str) -> list[int]:
        return self.bundle.list_for(user_id, model)

    # -------------------------------------------------------------- API of serving.demo.Demo
    def for_user(self, user_id: int, model: str | None = None, exclude_app_ids=None) -> dict:
        model = model or self.default_model
        if model not in self.models:
            raise ValueError(f"unknown model {model!r}; available: {', '.join(self.models)}")
        excl = {int(a) for a in exclude_app_ids or []}
        if not self.bundle.has_user(user_id):
            ids, sc = zip(*self.popular(excl), strict=True)
            mode = "fallback:popularity (history-masked)" if excl else "fallback:popularity (no history)"
            return {"user_id": user_id, "mode": mode, "items": self._rows(list(ids), ["popularity"] * len(ids),
                                                                           list(sc))}
        apps = [a for a in self.bundle.list_for(user_id, model) if a not in excl][: self.k]
        src = [model] * len(apps)
        if len(apps) < self.k and model != BACKFILL and BACKFILL in self.models:
            # short when the caller excluded games (or a content model had few candidates): the user's own
            # history-masked list of recent popularity fills the rest
            for a in self.bundle.list_for(user_id, BACKFILL):
                if len(apps) >= self.k:
                    break
                if a not in apps and a not in excl:
                    apps.append(a)
                    src.append(f"{BACKFILL}-backfill")
        return {"user_id": user_id, "mode": f"precomputed:{model}", "run_id": self.run_id,
                "items": self._rows(apps, src)}

    def tag_scores(self, tags: list[str]) -> tuple[np.ndarray | None, list[str]]:
        """Cosine of a TF-IDF query of the given tags against every game (rows = item_idx) and the unknown tags."""
        norm = [t.strip().lower().replace(" ", "_").replace("-", "_") for t in tags]
        cols = [self.tag_vocab[t] for t in norm if t in self.tag_vocab]
        unknown = [t for t, n in zip(tags, norm, strict=True) if n not in self.tag_vocab]
        if not cols:
            return None, unknown
        q = np.zeros(self.bundle.x_tag.shape[1], np.float32)
        q[cols] = self.bundle.tag_idf[cols]
        q /= np.linalg.norm(q)
        return np.asarray(self.bundle.x_tag @ q).ravel(), unknown

    def for_new_user(self, tags: list[str]) -> dict:
        content, unknown = self.tag_scores(tags)
        if content is None:
            ids, sc = zip(*self.popular(), strict=True)
            return {"mode": "fallback:popularity (no known tags)",
                    "items": self._rows(list(ids), ["popularity"] * len(ids), list(sc))}
        pop = self.games["pop"].reindex(self.bundle.item_app).to_numpy(np.float64)
        # light popularity prior so niche zero-review items do not dominate equally-tagged hits
        score = content * (1 + 0.1 * np.log1p(pop) / max(1.0, np.log1p(pop.max())))
        top = [int(i) for i in np.argsort(-score, kind="stable")[: self.k] if score[i] > 0]
        apps = [int(self.bundle.item_app[i]) for i in top]
        return {"mode": "cold-start:tags", "unknown_tags": unknown,
                "items": self._rows(apps, ["cb-tags"] * len(apps), [float(score[i]) for i in top])}


def has_bundle(root: Path | str = SERVING_DIR) -> bool:
    return (Path(root) / "manifest.json").exists()


def games_frame(b: ServingBundle) -> pd.DataFrame:
    return b.games
