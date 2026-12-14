"""Offline demo: precomputed top-K for known users, content/popularity fallback for new users.

Since the serving bundle v4.1 (scripts/demo/fetch_serving.py -> data/serving/v4.1/), `open_demo` returns a
serving.bundle.ServingDemo over it (every system of the manifest, loaded lazily). The `Demo` class below is the
pre-bundle path (deprecated), used only when data/serving/v4.1/ is absent.

No Spark and no Colab: artifacts are pulled once from the lake (SILO or local) into data/cache/<run_id>/ and read
with pyarrow/numpy.

Two sources of per-user lists:
- v4.1 (default when present): data/replay/topk_stream.parquet from scripts/demo/fetch_stream.py, the top-20 of the
  v4.1 systems (h1 = SASRec + 0.25*EASE weighted RRF, h1_new_hot, sasrec, ease, pop_recent_ext) for 100k users,
  frozen at 2022-11-01 (protocol B), over the extended catalog (cold games included). No scores in that file.
- v2 bundle (scripts/demo/fetch_bundle.py): catalog, CB tag matrix (cold-start by tags), popularity, and the legacy
  als / cb / popularity top-K (loaded only when one of those models is asked for)."""

from __future__ import annotations

import json
import re
from pathlib import Path

import numpy as np
import pyarrow.compute as pc
import pyarrow.parquet as pq

from steam_rec.common.config import REPO_ROOT, Config
from steam_rec.storage import paths
from steam_rec.storage.arrays import get_npy, get_npz
from steam_rec.storage.store import Store

CACHE = REPO_ROOT / "data" / "cache"
STREAM_DIR = REPO_ROOT / "data" / "replay"
V2_MODELS = ("als", "cb", "popularity")
DEFAULT_V41 = "h1"


RUN_ID_RE = re.compile(r"^\d{8}T\d{6}Z-")


def latest_run(store: Store) -> str:
    """Newest timestamped run with a finished 'recommend' stage; full-scale runs win over smoke/dev."""
    runs = sorted({k.split("/")[1] for k in store.list("artifacts/") if k.endswith("stages/recommend.json")
                   and RUN_ID_RE.match(k.split("/")[1])})
    if not runs:
        raise SystemExit("no run with a finished 'recommend' stage found in the lake")
    full = [r for r in runs if store.exists(paths.artifacts(r, "run.json"))
            and json.loads(store.get_text(paths.artifacts(r, "run.json"))).get("scale") == "full"]
    return (full or runs)[-1]


class Demo:
    def __init__(self, cfg: Config, store: Store, run_id: str | None = None, k: int = 10,
                 stream_dir: Path | None = None):
        self.store, self.k = store, k
        self.run_id = run_id or latest_run(store)  # v2 bundle: catalog, CB tags, popularity, legacy top-K
        self.dir = CACHE / self.run_id
        for sub in ("topk", "catalog", "topk_users"):
            self._pull(paths.artifacts(self.run_id, sub))
        self._topk_v2 = None
        self.catalog = pq.read_table(self.dir / "catalog").to_pandas().set_index("item_idx").sort_index()
        self.known_v2 = set(pq.read_table(self.dir / "topk_users").column("user_id").to_pylist())
        art = lambda *p: paths.artifacts(self.run_id, *p)
        self.pop = get_npy(store, art("models", "popularity.npy"))
        self.x_tag = get_npz(store, art("models", "cb_x_tag.npz"))
        self.tag_idf = get_npy(store, art("models", "cb_tag_idf.npy"))
        self.tag_vocab = {t: i for i, t in enumerate(json.loads(store.get_text(art("models", "cb_tag_vocab.json"))))}
        # games by app_id (the extended catalog once v4.1 is loaded); pop = v2 train popularity, 0 for cold games
        g = self.catalog.reset_index()
        self.games = g.assign(indexed=True, pop=self.pop[g.item_idx.to_numpy()]).set_index("app_id").drop(
            columns="item_idx")
        self.models, self.legacy_models, self.default_model = list(V2_MODELS), [], V2_MODELS[0]
        self.known, self.stream_run_id, self.stream_models = self.known_v2, None, []
        sd = Path(stream_dir or STREAM_DIR)
        if (sd / "topk_stream.parquet").exists() and (sd / "stream_manifest.json").exists():
            self._load_stream(sd)

    def _load_stream(self, sd: Path) -> None:
        man = json.loads((sd / "stream_manifest.json").read_text(encoding="utf-8"))
        models = list(man["models"])
        # run_id (a ~30-byte string on each of the 10M rows) is the same everywhere: read it from the manifest
        t = pq.read_table(sd / "topk_stream.parquet", columns=["user_id", "app_id", "rank", "model"],
                          read_dictionary=["model"]).unify_dictionaries().combine_chunks()
        col = t.column("model").chunk(0)
        remap = np.array([models.index(m) for m in col.dictionary.to_pylist()], np.int8)
        user, rank = t.column("user_id").to_numpy(), t.column("rank").to_numpy()
        code = remap[col.indices.to_numpy()]
        order = np.lexsort((rank, code, user))
        self._s_user, self._s_model = user[order], code[order]
        self._s_app = t.column("app_id").to_numpy()[order]
        cat = pq.read_table(sd / "catalog.parquet").to_pandas().set_index("app_id")
        pop = self.games["pop"].reindex(cat.index).fillna(0.0).astype(np.float32)
        self.games = cat.assign(pop=pop)
        self.stream_models = models
        self.models = [DEFAULT_V41, *[m for m in models if m != DEFAULT_V41]] if DEFAULT_V41 in models else models
        self.legacy_models, self.default_model = list(V2_MODELS), self.models[0]
        self.known, self.stream_run_id = set(np.unique(self._s_user).tolist()), man["run_id"]

    @property
    def topk(self):
        """Legacy v2 top-K (als / cb / popularity): read on first use only."""
        if self._topk_v2 is None:
            self._topk_v2 = pq.read_table(self.dir / "topk")
        return self._topk_v2

    def _pull(self, prefix: str) -> None:
        for key in self.store.list(prefix + "/"):
            if key.endswith(".parquet"):
                dst = self.dir / key[len(paths.artifacts(self.run_id)) + 1:]
                if not dst.exists():
                    self.store.get_file(key, dst)

    def _rows(self, item_idx: list[int], scores: list[float], source: str) -> list[dict]:
        out = []
        for rank, (i, s) in enumerate(zip(item_idx, scores, strict=True), 1):
            g = self.catalog.loc[i]
            out.append({"rank": rank, "app_id": int(g.app_id), "title": g.title, "score": round(float(s), 4),
                        "rating": g.rating, "tags": list(g.tags[:5]) if g.tags is not None else [],
                        "source": source, "indexed": True})
        return out

    def _game_rows(self, app_ids: list[int], sources: list[str]) -> list[dict]:
        """Rows for the v4.1 lists: games by app_id from the extended catalog; the source file has no scores."""
        out = []
        for rank, (a, src) in enumerate(zip(app_ids, sources, strict=True), 1):
            g = self.games.loc[a]
            out.append({"rank": rank, "app_id": int(a), "title": g.title, "score": None, "rating": g.rating,
                        "tags": list(g.tags[:5]) if g.tags is not None else [], "source": src,
                        "indexed": bool(g.indexed)})
        return out

    def stream_list(self, user_id: int, model: str) -> list[int]:
        """The user's precomputed v4.1 top-20 (app_ids in rank order); [] when the user has none."""
        lo, hi = np.searchsorted(self._s_user, [user_id, user_id + 1])
        sel = self._s_model[lo:hi] == self.stream_models.index(model)
        return [int(a) for a in self._s_app[lo:hi][sel]]

    def popular(self, exclude: set[int] = frozenset()) -> list[tuple[int, float]]:
        order = np.argsort(-self.pop)
        return [(int(i), float(self.pop[i])) for i in order if int(i) not in exclude][: self.k]

    def _app_to_idx(self, app_ids) -> set[int]:
        a2i = dict(zip(self.catalog["app_id"].astype(int), self.catalog.index.astype(int), strict=True))
        return {a2i[int(a)] for a in app_ids if int(a) in a2i}

    def for_user(self, user_id: int, model: str | None = None, exclude_app_ids=None) -> dict:
        """model: one of self.models (v4.1 systems, default h1) or self.legacy_models (v2 als | cb | popularity);
        None = self.default_model.
        exclude_app_ids: games the caller knows the user already reviewed/owns (e.g. from the web app's own history).
        Precomputed top-K already masks the user's full history; the fallback paths mask exclude_app_ids."""
        model = model or self.default_model
        if model not in self.models and model not in self.legacy_models:
            raise ValueError(f"unknown model {model!r}; available: {', '.join(self.models + self.legacy_models)}")
        if self.stream_run_id and model in self.stream_models:
            return self._for_user_stream(user_id, model, exclude_app_ids)
        return self._for_user_v2(user_id, model, exclude_app_ids)

    def _fallback(self, user_id: int, exclude: set[int]) -> dict:
        ids, sc = zip(*self.popular(exclude), strict=True)
        mode = "fallback:popularity (history-masked)" if exclude else "fallback:popularity (no history)"
        return {"user_id": user_id, "mode": mode, "items": self._rows(list(ids), list(sc), "popularity")}

    def _for_user_stream(self, user_id: int, model: str, exclude_app_ids) -> dict:
        excl = {int(a) for a in exclude_app_ids or []}
        if user_id not in self.known:
            return self._fallback(user_id, self._app_to_idx(excl))
        apps = [a for a in self.stream_list(user_id, model) if a not in excl][: self.k]
        src = [model] * len(apps)
        if len(apps) < self.k and model != "pop_recent_ext" and "pop_recent_ext" in self.stream_models:
            # short only when the caller excluded many games: backfill from the user's own (history-masked) list
            for a in self.stream_list(user_id, "pop_recent_ext"):
                if len(apps) >= self.k:
                    break
                if a not in apps and a not in excl:
                    apps.append(a)
                    src.append("pop_recent_ext-backfill")
        return {"user_id": user_id, "mode": f"precomputed:{model}", "run_id": self.stream_run_id,
                "items": self._game_rows(apps, src)}

    def _for_user_v2(self, user_id: int, model: str, exclude_app_ids) -> dict:
        exclude = self._app_to_idx(exclude_app_ids or [])
        if user_id not in self.known_v2:
            return self._fallback(user_id, exclude)
        t = self.topk.filter(pc.and_(pc.equal(self.topk["user_id"], user_id), pc.equal(self.topk["model"], model)))
        t = t.sort_by("rank").to_pandas().head(self.k)
        app2idx = {int(a): int(i) for i, a in self.catalog["app_id"].items()}
        rows = [(app2idx[int(a)], float(s)) for a, s in zip(t.app_id, t.score, strict=True)
                if app2idx[int(a)] not in exclude]
        idx, sc, src = [i for i, _ in rows], [s for _, s in rows], [model] * len(rows)
        if len(idx) < self.k:
            # CB can be short when the user's history items lack tags/description -> backfill from this user's
            # precomputed popularity list (already masks everything the user has reviewed)
            p = self.topk.filter(pc.and_(pc.equal(self.topk["user_id"], user_id),
                                         pc.equal(self.topk["model"], "popularity"))).sort_by("rank").to_pandas()
            for a, s in zip(p.app_id, p.score, strict=True):
                if len(idx) >= self.k:
                    break
                if app2idx[int(a)] not in idx and app2idx[int(a)] not in exclude:
                    idx.append(app2idx[int(a)])
                    sc.append(float(s))
                    src.append("popularity-backfill")
        rows = self._rows(idx, sc, model)
        for r, s in zip(rows, src, strict=True):
            r["source"] = s
        return {"user_id": user_id, "mode": f"precomputed:{model}", "run_id": self.run_id, "items": rows}

    def for_new_user(self, tags: list[str]) -> dict:
        norm = [t.strip().lower().replace(" ", "_").replace("-", "_") for t in tags]
        cols = [self.tag_vocab[t] for t in norm if t in self.tag_vocab]
        if not cols:
            ids, sc = zip(*self.popular(), strict=True)
            return {"mode": "fallback:popularity (no known tags)", "items": self._rows(list(ids), list(sc), "popularity")}
        q = np.zeros(self.x_tag.shape[1], np.float32)
        q[cols] = self.tag_idf[cols]
        q /= np.linalg.norm(q)
        content = np.asarray(self.x_tag @ q).ravel()
        # light popularity prior so niche zero-review items do not dominate equally-tagged hits
        score = content * (1 + 0.1 * np.log1p(self.pop) / max(1.0, np.log1p(self.pop.max())))
        top = np.argsort(-score)[: self.k]
        top = [int(i) for i in top if score[i] > 0]
        unknown = [t for t, n in zip(tags, norm, strict=True) if n not in self.tag_vocab]
        return {"mode": "cold-start:tags", "unknown_tags": unknown,
                "items": self._rows(top, [float(score[i]) for i in top], "cb-tags")}


def open_demo(cfg: Config, store: Store, run_id: str | None = None, k: int = 10, serving_dir: Path | None = None):
    """ServingDemo over the serving bundle v4.1 when present, otherwise the deprecated v2 + data/replay Demo."""
    from steam_rec.serving.bundle import SERVING_DIR, ServingDemo, has_bundle

    sd = Path(serving_dir or SERVING_DIR)
    if has_bundle(sd):
        return ServingDemo(sd, k=k)
    return Demo(cfg, store, run_id, k)


def pretty(res: dict) -> str:
    lines = [f"# {res.get('mode')}" + (f"  (run {res['run_id']})" if "run_id" in res else "")]
    if res.get("unknown_tags"):
        lines.append(f"  unknown tags ignored: {res['unknown_tags']}")
    for r in res["items"]:
        lines.append(f"{r['rank']:>3}. {r['title'][:48]:<48} app={r['app_id']:<8} {r['rating'] or '':<24} "
                     f"[{', '.join(r['tags'])}]" + (f"  <{r['source']}>" if "backfill" in r["source"] else "")
                     + ("  [new: outside the CF index]" if not r.get("indexed", True) else ""))
    return "\n".join(lines)


def cache_dir(run_id: str) -> Path:
    return CACHE / run_id
