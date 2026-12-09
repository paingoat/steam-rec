"""Content-based with sentence embeddings: [w_tag·TF-IDF(tags,genres,categories) ⊕ w_emb·MiniLM(text)] -> L2 ->
item-kNN cosine (top-N neighbours, self excluded, positive only) -> user score = Σ_hist confidence · sim.
X_tag is the one the Spark `train` stage built (models/cb_x_tag.npz); embeddings are computed once and cached
(v3/cb_emb/item_emb.npy) — Two-Tower reuses them as item content features."""

from __future__ import annotations

import numpy as np
import pandas as pd
from scipy import sparse

from steam_rec.models import gpu_common as gc
from steam_rec.models.gpu_common import FitData

MODEL_NAMES = ("sentence-transformers/all-MiniLM-L6-v2", "BAAI/bge-small-en-v1.5")


def item_text(items: pd.DataFrame, max_desc: int = 600) -> list[str]:
    def j(v):
        return ", ".join(v) if v is not None and len(v) else ""
    out = []
    for r in items.itertuples(index=False):
        parts = [str(r.title or ""), "Tags: " + j(r.tags), "Genres: " + j(getattr(r, "genres", None)),
                 str(getattr(r, "description", "") or "")[:max_desc]]
        out.append(". ".join(p for p in parts if p and not p.endswith(": ")))
    return out


def embed(texts: list[str], batch: int = 256) -> tuple[np.ndarray, str]:
    from sentence_transformers import SentenceTransformer

    dev = "cuda" if gc.device() is not None else "cpu"
    last = None
    for name in MODEL_NAMES:
        try:
            m = SentenceTransformer(name, device=dev)
            e = m.encode(texts, batch_size=batch, normalize_embeddings=True, show_progress_bar=False,
                         convert_to_numpy=True)
            return e.astype(np.float32), name
        except Exception as ex:  # noqa: BLE001 - fall back to the second model, re-raise if both fail
            last = ex
    raise RuntimeError(f"no embedding model could be loaded: {last}")


def knn_dense(x: np.ndarray, n_neighbors: int, block: int = 1024) -> sparse.csr_matrix:
    """Same output as cb_tfidf.item_knn, for a dense L2-normalised item matrix (GPU if available)."""
    n = x.shape[0]
    kk = min(n_neighbors, n - 1)
    dev = gc.device()
    rows, cols, vals = [], [], []
    if dev is not None:
        import torch

        xt = torch.as_tensor(x, device=dev)
    for s in range(0, n, block):
        e = min(n, s + block)
        if dev is not None:
            sim = xt[s:e] @ xt.T
            sim[torch.arange(e - s, device=dev), torch.arange(s, e, device=dev)] = 0.0
            tv, top = torch.topk(sim, kk, dim=1)
            tv, top = tv.cpu().numpy(), top.cpu().numpy()
        else:
            sim = x[s:e] @ x.T
            sim[np.arange(e - s), np.arange(s, e)] = 0.0
            top = np.argpartition(-sim, kk - 1, axis=1)[:, :kk]
            tv = np.take_along_axis(sim, top, axis=1)
        keep = tv > 0
        rr = np.repeat(np.arange(s, e), kk).reshape(e - s, kk)
        rows.append(rr[keep])
        cols.append(top[keep])
        vals.append(tv[keep].astype(np.float32))
    return sparse.csr_matrix((np.concatenate(vals), (np.concatenate(rows), np.concatenate(cols))), shape=(n, n))


def combined(x_tag: sparse.csr_matrix, emb: np.ndarray, w_tag: float, w_emb: float) -> np.ndarray:
    xt = np.asarray(x_tag.todense(), np.float32) * w_tag
    m = np.hstack([xt, emb * w_emb]).astype(np.float32)
    nrm = np.linalg.norm(m, axis=1, keepdims=True)
    nrm[nrm == 0] = 1.0
    return m / nrm


def scorer(fd: FitData, sim: sparse.csr_matrix):
    def score(users):
        s = np.asarray((fd.X[users] @ sim).todense(), np.float32)
        s[s <= 0] = -np.inf  # zero-score items carry no signal -> not recommendable (same as kind 'cb')
        return s
    return score


def fit(fd: FitData, params: dict, hooks):
    """hooks: {'x_tag': CSR, 'emb': dense [n_items, d]} provided by the pipeline."""
    sim = knn_dense(combined(hooks["x_tag"], hooks["emb"], float(params.get("w_tag", 1.0)),
                             float(params["w_emb"])), int(params["neighbors"]))
    hooks["extra"] = {"sim_nnz": int(sim.nnz)}
    return scorer(fd, sim)


def fit_ext(fd: FitData, params: dict, hooks):
    """v4: the same item-kNN over the EXTENDED item space (rows 0..n_items-1 = indexed items, then cold catalog
    items). hooks: {'x_tag': CSR [n_ext, V], 'emb': dense [n_ext, d]}. Neighbours of an indexed item may be cold
    items, so a user's (indexed) history scores cold items from content alone: score = X_user @ S[:n_items]."""
    sim = knn_dense(combined(hooks["x_tag"], hooks["emb"], float(params.get("w_tag", 1.0)),
                             float(params["w_emb"])), int(params["neighbors"]))
    sim = sim[:fd.n_items]
    hooks["extra"] = {"sim_nnz": int(sim.nnz), "cold_links": int((sim.indices >= fd.n_items).sum())}
    return scorer(fd, sim.tocsr())
