"""Re-ranking theo rule khi có event mới (không phải model inference).

Event = một review/lượt chơi mới của user: {user_id, app_id, is_recommended, hours, ts}. Nguồn:
- topic Kafka `steam.web.events` (nút "I just played this" trên web -> POST /api/events -> producer), và tuỳ chọn
  `steam.reviews` (replay của producer, STEAM_REC_RERANK_REVIEWS=1). Topic riêng để event của web không làm lệch
  hit-rate tham chiếu của replay;
- không có Kafka (STEAM_REC_KAFKA trống): POST /api/events ghi thẳng vào bộ nhớ, tính năng vẫn chạy.

Rule áp lên top-K tính sẵn khi gọi /api/recommend (list đóng băng không đổi):
1. bỏ mọi game user vừa có event (đã chơi/review), list được backfill như mọi exclude;
2. event tích cực trên game g: điểm = 1/(60 + hạng) + λ · max_g cos_tag(item, g)  (CB tag của bundle);
3. event tiêu cực: trừ λ · max cos_tag(item, g);
4. sắp lại theo điểm: chỉ đổi thứ tự trong list, ví dụ vừa chơi một game FPS thì game FPS trong list lên trên.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid
from collections import OrderedDict, deque

import numpy as np

LOG = logging.getLogger("steam_rec.web.rerank")
TOPIC = os.environ.get("STEAM_REC_WEB_TOPIC", "steam.web.events")
LAMBDA = float(os.environ.get("STEAM_REC_RERANK_LAMBDA", "0.004"))
MAX_EVENTS = 10          # per user
MAX_USERS = 50_000       # LRU bound of the in-memory store


class EventStore:
    """Last MAX_EVENTS events per user, LRU over users; thread-safe. wait_for(id) lets POST /api/events return only
    once the consumer has read the event back from Kafka (the feed is then up to date)."""

    def __init__(self, max_users: int = MAX_USERS):
        self._d: OrderedDict[int, deque] = OrderedDict()
        self._lock = threading.Lock()
        self._seen: dict[str, threading.Event] = {}
        self.max_users = max_users
        self.consumed = 0

    def add(self, e: dict) -> None:
        uid = int(e["user_id"])
        with self._lock:
            q = self._d.get(uid)
            if q is None:
                q = self._d[uid] = deque(maxlen=MAX_EVENTS)
            q.append(e)
            self._d.move_to_end(uid)
            while len(self._d) > self.max_users:
                self._d.popitem(last=False)
            self.consumed += 1
            ev = self._seen.pop(e.get("event_id", ""), None)
        if ev is not None:
            ev.set()

    def get(self, user_id: int) -> list[dict]:
        with self._lock:
            return list(self._d.get(int(user_id), ()))

    def clear(self, user_id: int) -> int:
        with self._lock:
            q = self._d.pop(int(user_id), None)
            return len(q or ())

    def expect(self, event_id: str) -> threading.Event:
        ev = threading.Event()
        with self._lock:
            self._seen[event_id] = ev
        return ev

    def users(self) -> int:
        with self._lock:
            return len(self._d)


class KafkaBridge:
    """Producer for POST /api/events and a consumer thread that feeds the EventStore."""

    def __init__(self, bootstrap: str, store: EventStore, with_reviews: bool = False):
        from confluent_kafka import Consumer, Producer

        self.bootstrap, self.store = bootstrap, store
        self.topics = [TOPIC] + (["steam.reviews"] if with_reviews else [])
        self.producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 0, "acks": "1"})
        self.consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"web-rerank-{uuid.uuid4().hex[:8]}",
                                  "auto.offset.reset": "latest", "enable.auto.commit": False})
        self.consumer.subscribe(self.topics)
        self._stop = threading.Event()
        self.thread = threading.Thread(target=self._run, name="web-rerank-consumer", daemon=True)
        self.errors = 0
        self.thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                msg = self.consumer.poll(0.2)
            except Exception as e:  # noqa: BLE001 - keep the web alive if the broker goes away
                self.errors += 1
                LOG.warning("kafka poll failed: %s", e)
                time.sleep(1)
                continue
            if msg is None or msg.error():
                continue
            try:
                e = json.loads(msg.value())
                if e.get("user_id") is None or e.get("app_id") is None:
                    continue
                e.setdefault("source", msg.topic())
                self.store.add(e)
            except (ValueError, TypeError):
                continue

    def send(self, e: dict) -> None:
        self.producer.produce(TOPIC, key=str(e["user_id"]), value=json.dumps(e))
        if self.producer.flush(5) != 0:
            raise RuntimeError("kafka: event not delivered within 5 s")

    def close(self) -> None:
        self._stop.set()
        self.thread.join(timeout=3)
        self.consumer.close()


def tag_sim(demo, a: list[int], b: list[int]) -> np.ndarray:
    """cos_tag between games a (rows) and b (cols), from the bundle's L2-normalised CB tag matrix; 0 if unknown."""
    bundle = getattr(demo, "bundle", None)
    if bundle is None or not a or not b:
        return np.zeros((len(a), len(b)), np.float32)
    idx = demo.games["item_idx"]
    ia = [int(idx.get(x, -1)) for x in a]
    ib = [int(idx.get(x, -1)) for x in b]
    x = bundle.x_tag
    sa = x[[max(i, 0) for i in ia]]
    sb = x[[max(i, 0) for i in ib]]
    s = np.asarray((sa @ sb.T).todense(), np.float32)
    s[[k for k, i in enumerate(ia) if i < 0], :] = 0.0
    s[:, [k for k, i in enumerate(ib) if i < 0]] = 0.0
    return s


def apply(demo, res: dict, events: list[dict], lam: float = LAMBDA) -> dict:
    """res = for_user(...) computed with every event game excluded. Re-orders res["items"] by the rule above and
    adds prev_rank / boost per item and a `rerank` block."""
    items = res["items"]
    pos = [int(e["app_id"]) for e in events if e.get("is_recommended", True)]
    neg = [int(e["app_id"]) for e in events if not e.get("is_recommended", True)]
    apps = [int(it["app_id"]) for it in items]
    boost = np.zeros(len(items), np.float32)
    if pos:
        boost += lam * tag_sim(demo, apps, pos).max(axis=1)
    if neg:
        boost -= lam * tag_sim(demo, apps, neg).max(axis=1)
    score = np.array([1.0 / (60 + it["rank"]) for it in items], np.float32) + boost
    order = np.argsort(-score, kind="stable")
    out = []
    for new_rank, j in enumerate(order, 1):
        it = dict(items[j])
        it["prev_rank"], it["rank"], it["boost"] = it["rank"], new_rank, round(float(boost[j]), 5)
        out.append(it)
    moved = sum(1 for it in out if it["rank"] != it["prev_rank"])
    return {**res, "items": out, "rerank": {"applied": True, "lambda": lam, "moved": moved}}
