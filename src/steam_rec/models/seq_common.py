"""Training loop shared by the torch models (SASRec, Two-Tower): epochs with early stopping on a validation
subset (hooks['val_eval'](score_fn) -> NDCG@K), or a fixed number of epochs (hooks['epochs'], used for the
test-time refit with the epoch count selected on validation). Wall-clock budget per fit via params['max_minutes']."""

from __future__ import annotations

import copy
import time

from steam_rec.common.logging import LOG


def train_loop(model, step_epoch, make_scorer, params: dict, hooks: dict, name: str):
    fixed = hooks.get("epochs")
    max_ep = int(fixed or params.get("max_epochs", 10))
    patience = int(params.get("patience", 2))
    deadline = time.time() + 60 * float(params.get("max_minutes", 45))
    best, best_state, best_ep, bad, hist = -1.0, None, 0, 0, []
    for ep in range(1, max_ep + 1):
        t0 = time.time()
        loss = step_epoch(ep)
        rec = {"epoch": ep, "loss": round(float(loss), 5), "s": round(time.time() - t0, 1)}
        if fixed is None and hooks.get("val_eval") is not None:
            model.eval()
            rec["val_ndcg"] = hooks["val_eval"](make_scorer())
            model.train()
            if rec["val_ndcg"] > best:
                best, best_ep, bad = rec["val_ndcg"], ep, 0
                best_state = copy.deepcopy(model.state_dict())
            else:
                bad += 1
        hist.append(rec)
        LOG.info("%s %s", name, rec)
        if fixed is None and bad >= patience:
            break
        if time.time() > deadline:
            LOG.warning("%s: time budget reached after epoch %d", name, ep)
            break
    if best_state is not None:
        model.load_state_dict(best_state)
    model.eval()
    hooks["extra"] = {"epochs": best_ep or len(hist), "history": hist}
    if hooks.get("save_state"):   # v4: weights kept for serving (CPU copy; the caller saves and drops it)
        hooks["extra"]["state_dict"] = {k: v.detach().cpu().clone() for k, v in model.state_dict().items()}
    return make_scorer()
