"""Two-Tower retrieval. Item tower: id embedding + linear projection of content (MiniLM item embedding, if
available), L2-normalised. User tower: MLP over the mean of the item-tower vectors of the user's history
(last `maxlen` positives), L2-normalised. Training: per user one random history item is the target, the rest
is the input; in-batch softmax with temperature and logQ (item frequency) correction, duplicate targets masked.

v4 (cold items): `id_dropout` > 0 zeroes the id embedding of an item occurrence with that probability while training,
so the content path alone must place items well; `hooks['emb_cold']` (content of items outside the index) appends
content-only vectors after the n_items indexed items, so the scorer returns [B, n_items + n_cold]."""

from __future__ import annotations

import numpy as np

from steam_rec.models.gpu_common import FitData
from steam_rec.models.seq_common import train_loop


def _net(n_items: int, d: int, content, p_drop: float = 0.0, content_cold=None):
    import torch
    from torch import nn

    class TwoTower(nn.Module):
        def __init__(self):
            super().__init__()
            self.item = nn.Embedding(n_items + 1, d, padding_idx=0)
            nn.init.normal_(self.item.weight, std=0.02)
            if content is not None:
                c = torch.as_tensor(np.vstack([np.zeros((1, content.shape[1]), np.float32), content]))
                self.register_buffer("content", c)
                self.proj = nn.Linear(c.shape[1], d, bias=False)
            else:
                self.content = None
            self.mlp = nn.Sequential(nn.Linear(d, 2 * d), nn.GELU(), nn.Linear(2 * d, d))
            self.p_drop = float(p_drop)
            if content_cold is not None and self.content is not None:
                self.register_buffer("content_cold", torch.as_tensor(np.asarray(content_cold, np.float32)))
            else:
                self.content_cold = None

        def items(self, idx=None):
            w = self.item.weight if idx is None else self.item(idx)
            if self.p_drop > 0 and self.training and idx is not None:
                keep = (torch.rand(w.shape[:-1], device=w.device) >= self.p_drop).unsqueeze(-1)
                w = w * keep.to(w.dtype)
            if self.content is not None:
                c = self.content if idx is None else self.content[idx]
                w = w + self.proj(c)
            return nn.functional.normalize(w, dim=-1)

        def cold_items(self):
            return nn.functional.normalize(self.proj(self.content_cold), dim=-1)

        def users(self, hist):                         # hist [B, L] item+1, 0 pad
            m = (hist > 0).float().unsqueeze(-1)
            v = (self.items(hist) * m).sum(1) / m.sum(1).clamp_min(1.0)
            return nn.functional.normalize(self.mlp(v) + v, dim=-1)

    return TwoTower()


def fit(fd: FitData, params: dict, hooks: dict):
    import torch
    import torch.nn.functional as F

    dev = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    torch.manual_seed(42)
    maxlen, d, tau = int(params.get("maxlen", 50)), int(params["d"]), float(params.get("tau", 0.05))
    seq = fd.seq(maxlen)
    lens = (seq > 0).sum(1)
    users = np.flatnonzero(lens >= 2)
    seq_t, lens_t = torch.as_tensor(seq, device=dev), torch.as_tensor(lens, device=dev)
    freq = np.bincount(fd.inter["item_idx"].to_numpy(), minlength=fd.n_items).astype(np.float64) + 1.0
    logq = torch.as_tensor(np.log(np.concatenate([[1.0], freq / freq.sum()])), device=dev, dtype=torch.float32)
    net = _net(fd.n_items, d, hooks.get("emb") if params.get("content", True) else None,
               float(params.get("id_dropout", 0.0)), hooks.get("emb_cold")).to(dev)
    opt = torch.optim.AdamW(net.parameters(), lr=float(params.get("lr", 1e-3)))
    bs = int(params.get("batch", 4096))
    rng = np.random.default_rng(42)
    amp = {"device_type": "cuda", "dtype": torch.bfloat16, "enabled": dev.type == "cuda"}

    def step_epoch(_ep):
        net.train()
        perm = rng.permutation(users)
        tot, nb = 0.0, 0
        for s in range(0, len(perm), bs):
            ub = torch.as_tensor(perm[s:s + bs], device=dev)
            h, ln = seq_t[ub], lens_t[ub]
            # pick one real position per row (right-aligned: real items are the last `ln` columns)
            off = (torch.rand(len(ub), device=dev) * ln).long()
            col = maxlen - 1 - off
            tgt = h[torch.arange(len(ub), device=dev), col]
            inp = h.clone()
            inp[torch.arange(len(ub), device=dev), col] = 0
            with torch.autocast(**amp):
                u = net.users(inp)
                v = net.items(tgt)
                logits = (u @ v.T).float() / tau - logq[tgt][None, :]
            dup = (tgt[None, :] == tgt[:, None]) & ~torch.eye(len(ub), dtype=torch.bool, device=dev)
            logits = logits.masked_fill(dup, -1e4)
            loss = F.cross_entropy(logits, torch.arange(len(ub), device=dev))
            opt.zero_grad(set_to_none=True)
            loss.backward()
            opt.step()
            tot, nb = tot + float(loss), nb + 1
        return tot / max(1, nb)

    def make_scorer():
        with torch.no_grad():
            items = net.items()[1:].float()
            if net.content_cold is not None:
                items = torch.cat([items, net.cold_items().float()])

        @torch.no_grad()
        def score(uu):
            with torch.autocast(**amp):
                u = net.users(seq_t[torch.as_tensor(uu, device=dev, dtype=torch.long)])
            return u.float() @ items.T
        return score

    return train_loop(net, step_epoch, make_scorer, params, hooks, "two_tower")
