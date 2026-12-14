"""streaming.rerank_eval: frozen vs re-ranked hit@k on a tiny replay."""

import datetime as dt

import numpy as np
import pandas as pd
from scipy import sparse

from streaming.rerank_eval import evaluate


def test_rerank_eval_moves_similar_game_up_and_drops_played():
    # user 1 top-3: 10, 11, 12; game 12 shares its tag with game 20 (played first), 10 is played too
    lists = {1: np.array([10, 11, 12])}
    row = {10: 0, 11: 1, 12: 2, 20: 3}
    x = sparse.csr_matrix(np.array([[1, 0], [1, 0], [0, 1], [0, 1]], np.float32))
    d = dt.date(2022, 11, 1)
    replay = pd.DataFrame({"user_id": [1, 1, 1, 2], "app_id": [20, 10, 12, 10], "is_recommended": [True, False, True, True],
                           "date": [d, d, d + dt.timedelta(days=1), d]})
    out = evaluate(lists, row, x, replay, lam=0.01, k=1)
    # events: 20 (no history; frozen top-1 = 10, miss), 12 (history 20+, 10-: re-ranked top-1 = 12, hit)
    assert out["events"] == 2 and out["events_with_history"] == 1
    assert out["hit@1_frozen"] == 0.0 and out["hit@1_rerank"] == 0.5 and out["hit@20_frozen"] == 0.5
