"""SASRec (Kang & McAuley 2018), causal self-attention over the user's chronological positives (last `maxlen`).
Loss: sampled softmax with `n_neg` uniform negatives shared by the batch; bf16 autocast on GPU. Scoring: hidden
state at the last position · item embeddings."""

from __future__ import annotations

import math

import numpy as np

from steam_rec.models.gpu_common import FitData
from steam_rec.models.seq_common import train_loop


def _net(n_items: int, d: int, maxlen: int, blocks: int, heads: int, dropout: float):
    import torch
    from torch import nn

    class SASRec(nn.Module):
        def __init__(self):
            super().__init__()
            self.item = nn.Embedding(n_items + 1, d, padding_idx=0)
            self.pos = nn.Embedding(maxlen, d)
            layer = nn.TransformerEncoderLayer(d, heads, 2 * d, dropout, batch_first=True, norm_first=True,
                                               activation="gelu")
            self.enc = nn.TransformerEncoder(layer, blocks, enable_nested_tensor=False)
            self.ln = nn.LayerNorm(d)
            self.drop = nn.Dropout(dropout)
            self.register_buffer("causal", torch.triu(torch.ones(maxlen, maxlen, dtype=torch.bool), 1))
            nn.init.normal_(self.item.weight, std=0.02)

        def forward(self, seq):
            keep = (seq > 0).unsqueeze(-1)
            x = self.item(seq) * math.sqrt(d) + self.pos.weight[None, :, :]
            x = self.drop(x) * keep
            return self.ln(self.enc(x, mask=self.causal, is_causal=True)) * keep

    return SASRec()


def fit(fd: FitData, params: dict, hooks: dict):
    import torch
    import torch.nn.functional as F

    dev = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    torch.manual_seed(42)
    maxlen, d = int(params.get("maxlen", 50)), int(params["d"])
    seq = fd.seq(maxlen + 1)                                   # input = [:-1], target = [1:]
    users = np.flatnonzero((seq > 0).sum(1) >= 2)
    seq_t = torch.as_tensor(seq, device=dev)
    net = _net(fd.n_items, d, maxlen, int(params.get("blocks", 2)), int(params.get("heads", 2)),
               float(params.get("dropout", 0.2))).to(dev)
    opt = torch.optim.AdamW(net.parameters(), lr=float(params.get("lr", 1e-3)), weight_decay=0.0)
    bs, n_neg = int(params.get("batch", 512)), int(params.get("n_neg", 256))
    rng = np.random.default_rng(42)
    amp = {"device_type": "cuda", "dtype": torch.bfloat16, "enabled": dev.type == "cuda"}

    def step_epoch(_ep):
        net.train()
        perm = rng.permutation(users)
        tot, nb = 0.0, 0
        for s in range(0, len(perm), bs):
            b = seq_t[torch.as_tensor(perm[s:s + bs], device=dev)]
            inp, tgt = b[:, :-1], b[:, 1:]
            valid = (tgt > 0) & (inp > 0)
            if not valid.any():
                continue
            negs = torch.randint(1, fd.n_items + 1, (n_neg,), device=dev)
            with torch.autocast(**amp):
                h = net(inp)[valid]                                  # [P, d]
                pos = (h * net.item(tgt[valid])).sum(-1, keepdim=True)
                neg = h @ net.item(negs).T                           # [P, n_neg]
                neg = neg.masked_fill(negs[None, :] == tgt[valid][:, None], -1e4)
                logits = torch.cat([pos, neg], 1).float()
                loss = F.cross_entropy(logits, torch.zeros(len(logits), dtype=torch.long, device=dev))
            opt.zero_grad(set_to_none=True)
            loss.backward()
            torch.nn.utils.clip_grad_norm_(net.parameters(), 5.0)
            opt.step()
            tot, nb = tot + float(loss), nb + 1
        return tot / max(1, nb)

    def make_scorer():
        inp_all = seq_t[:, 1:]                                       # most recent `maxlen` items

        @torch.no_grad()
        def score(u):
            with torch.autocast(**amp):
                h = net(inp_all[torch.as_tensor(u, device=dev, dtype=torch.long)])[:, -1, :]
                return (h @ net.item.weight[1:].T).float()
        return score

    return train_loop(net, step_epoch, make_scorer, params, hooks, "sasrec")
