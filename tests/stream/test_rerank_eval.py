"""streaming.rerank_eval and the shared re-ranking rule on a tiny catalog."""

import datetime as dt

import numpy as np
import pandas as pd

from steam_rec.serving import rerank as rule
from streaming.rerank_eval import evaluate


class FakeDemo:
    """games 10, 11 (tag a), 12 and 20 (tag fps); tag_scores = exact tag match over item_idx 0..3."""

    def __init__(self):
        self.games = pd.DataFrame({"item_idx": [0, 1, 2, 3], "tags": [["a"], ["a"], ["fps"], ["fps"]]},
                                  index=[10, 11, 12, 20])

    def tag_scores(self, tags):
        return np.array([float(t[0] in tags) for t in self.games["tags"]]), []


def test_boost_is_centred_and_moves_similar_game_up():
    sim = rule.TagSim(FakeDemo())
    b = rule.boosts(sim, [10, 11, 12], liked=[20], disliked=[], lam=0.01)
    assert np.isclose(b.sum(), 0.0) and b[2] > 0 > b[0]
    assert list(rule.order(np.array([1, 2, 3]), b)) == [2, 0, 1]


def test_rerank_eval_counts_frozen_and_reranked_hits():
    lists = {1: [10, 11, 12]}
    d = dt.date(2022, 11, 1)
    replay = pd.DataFrame({"user_id": [1, 1, 1, 2], "app_id": [20, 10, 12, 10], "is_recommended": [True, False, True, True],
                           "date": [d, d, d + dt.timedelta(days=1), d]})
    out = evaluate(lists, rule.TagSim(FakeDemo()), replay, [0.01], k=1)
    # events: 20 (no history; frozen top-1 = 10, miss), 12 (history 20+, 10-: re-ranked top-1 = 12, hit)
    assert out["events"] == 2 and out["events_with_history"] == 1
    assert out["hit@1_frozen"] == 0.0 and out["hit@1_rerank_lam0.01"] == 0.5 and out["hit@20_frozen"] == 0.5
