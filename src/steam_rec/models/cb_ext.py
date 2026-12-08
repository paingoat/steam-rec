"""v4 content-based over the EXTENDED item space (indexed items first, then cold catalog items).

Item vector z = L2([w_tag · TF-IDF(tags ∪ genres) ⊕ w_emb · MiniLM(text)]). User profile = L2(Σ_hist confidence · z)
over the fit-window history (indexed items only), score = profile · z for every extended item, so items without a
single training interaction (cold) are scored from content alone."""

from __future__ import annotations

import numpy as np
from scipy import sparse

from steam_rec.models import gpu_common as gc
from steam_rec.models.gpu_common import FitData


def tag_tfidf(tag_lists: list) -> sparse.csr_matrix:
    vocab: dict[str, int] = {}
    rows, cols = [], []
    for i, tags in enumerate(tag_lists):
        for t in {str(x).strip().lower() for x in (tags if tags is not None else []) if str(x).strip()}:
            rows.append(i)
            cols.append(vocab.setdefault(t, len(vocab)))
    n = len(tag_lists)
    x = sparse.csr_matrix((np.ones(len(rows), np.float32), (rows, cols)), shape=(n, max(1, len(vocab))))
    df = np.asarray((x > 0).sum(0)).ravel()
    idf = np.log((1 + n) / (1 + df)).astype(np.float32) + 1.0
    return x @ sparse.diags(idf)


def item_matrix(x_tag: sparse.csr_matrix, emb: np.ndarray, w_tag: float, w_emb: float) -> np.ndarray:
    xt = sparse.csr_matrix(x_tag, dtype=np.float32)
    nt = np.sqrt(np.asarray(xt.multiply(xt).sum(1)).ravel())
    nt[nt == 0] = 1.0
    xt = sparse.diags(1.0 / nt) @ xt
    m = np.hstack([np.asarray(xt.todense(), np.float32) * w_tag, np.asarray(emb, np.float32) * w_emb])
    nrm = np.linalg.norm(m, axis=1, keepdims=True)
    nrm[nrm == 0] = 1.0
    return (m / nrm).astype(np.float32)


def fit(fd: FitData, params: dict, hooks: dict):
    """hooks['z']: [n_ext, d] item matrix (rows 0..n_items-1 = indexed items)."""
    z = np.asarray(hooks["z"], np.float32)
    dev = gc.device()
    if dev is not None:
        zt = gc.torch.as_tensor(z, device=dev)
        zc = zt[:fd.n_items]

        def score(users):
            p = gc.csr_rows_dense(fd.X, np.asarray(users), dev) @ zc
            p = gc.torch.nn.functional.normalize(p, dim=-1)
            s = p @ zt.T
            s[p.abs().sum(1) == 0] = -np.inf
            return s
        return score
    zc = z[:fd.n_items]

    def score_np(users):
        p = np.asarray(fd.X[np.asarray(users)] @ zc, np.float32)
        nrm = np.linalg.norm(p, axis=1, keepdims=True)
        empty = nrm[:, 0] == 0
        nrm[empty] = 1.0
        s = (p / nrm) @ z.T
        s[empty] = -np.inf
        return s
    return score_np
