"""Replay test-period reviews into Kafka as if they were happening live (docs/streaming-kafka.md, section 7).

    uv run --group stream python -m streaming.producer --rate 1000 --limit 10000

Reads data/replay/replay_test.parquet in `date` order and sends one JSON message per review to topic
`steam.reviews`, key = user_id (all reviews of a user land in one partition, in order). `--rate` paces the send
(events/second, 0 = as fast as possible); `date` has no time of day, so the rate alone sets replay speed.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import time
from collections.abc import Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

REPLAY = Path("data/replay/replay_test.parquet")
TOPIC = "steam.reviews"
BOOTSTRAP = "127.0.0.1:9094"
COLUMNS = ["user_id", "app_id", "is_recommended", "hours", "date"]


def load_events(path: Path, start_date: dt.date | None = None, limit: int | None = None) -> pa.Table:
    """The replay sorted by `date` (stable, so file order is kept within a day)."""
    table = pq.read_table(path, columns=COLUMNS)
    if start_date is not None:
        table = table.filter(pc.greater_equal(table["date"], start_date))
    table = table.take(pc.sort_indices(table, sort_keys=[("date", "ascending")]))
    if limit is not None:
        table = table.slice(0, limit)
    return table


def iter_rows(table: pa.Table, batch: int = 10_000) -> Iterator[dict]:
    """Rows as dicts, a batch at a time (2.3M dicts at once would cost ~1 GB)."""
    for rb in table.to_batches(max_chunksize=batch):
        yield from rb.to_pylist()


def to_message(row: dict, sent_at: dt.datetime) -> tuple[str, str]:
    """(key, JSON value) for one review. Float32 hours are rounded so 175.1 does not become 175.10000610."""
    value = {
        "user_id": int(row["user_id"]),
        "app_id": int(row["app_id"]),
        "is_recommended": bool(row["is_recommended"]),
        "hours": round(float(row["hours"]), 2),
        "date": row["date"].isoformat(),
        "sent_at": sent_at.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }
    return str(value["user_id"]), json.dumps(value, separators=(",", ":"))


def paced(n: int, rate: float, chunk: int) -> Iterator[int]:
    """Yield 0..n-1, sleeping between chunks so the average speed stays at `rate` events/s (0 = no limit)."""
    t0 = time.perf_counter()
    for i in range(n):
        if rate > 0 and i % chunk == 0:
            ahead = t0 + i / rate - time.perf_counter()
            if ahead > 0:
                time.sleep(ahead)
        yield i


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--rate", type=float, default=1000, help="events/second, 0 = unlimited (default 1000)")
    ap.add_argument("--limit", type=int, default=None, help="send only the first N reviews")
    ap.add_argument("--start-date", type=dt.date.fromisoformat, default=None, help="YYYY-MM-DD, skip earlier days")
    ap.add_argument("--bootstrap", default=BOOTSTRAP)
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--replay", type=Path, default=REPLAY)
    args = ap.parse_args(argv)

    from confluent_kafka import Producer  # optional dependency group `stream`

    events = load_events(args.replay, args.start_date, args.limit)
    n = events.num_rows
    print(f"replay: {n:,} reviews -> {args.topic} @ {args.bootstrap}, rate={args.rate:g}/s", flush=True)

    errors = 0

    def on_delivery(err, _msg) -> None:
        nonlocal errors
        if err is not None:
            errors += 1
            if errors <= 5:
                print(f"delivery failed: {err}", flush=True)

    producer = Producer({
        "bootstrap.servers": args.bootstrap,
        "enable.idempotence": True,  # broker drops retried duplicates, so counts downstream stay exact
        "acks": "all",
        "linger.ms": 5,
        "compression.type": "lz4",
        "partitioner": "murmur2_random",  # same key -> partition mapping as the Java client
    })

    chunk = max(1, int(args.rate) // 100) if args.rate > 0 else 1000
    t0 = last = time.perf_counter()
    for i, row in zip(paced(n, args.rate, chunk), iter_rows(events), strict=True):
        key, value = to_message(row, dt.datetime.now(dt.UTC))
        while True:
            try:
                producer.produce(args.topic, key=key, value=value, on_delivery=on_delivery)
                break
            except BufferError:  # local queue full: let librdkafka drain it
                producer.poll(0.1)
        producer.poll(0)
        now = time.perf_counter()
        if now - last >= 5:
            print(f"  sent {i + 1:,} ({(i + 1) / (now - t0):,.0f}/s), last date {row['date']}", flush=True)
            last = now

    left = producer.flush(60)
    took = time.perf_counter() - t0
    print(f"done: {n:,} sent in {took:,.1f}s ({n / max(took, 1e-9):,.0f}/s), "
          f"delivery errors {errors}, undelivered {left}", flush=True)
    if errors or left:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
