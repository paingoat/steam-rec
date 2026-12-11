import datetime as dt
import json

import pyarrow as pa
import pyarrow.parquet as pq

from streaming.check_reference import compare, stream_totals
from streaming.stream_job import hitrate_partial, hot_partial, load_user_recs, parse

D1, D2 = dt.date(2022, 11, 20), dt.date(2022, 11, 21)  # Sunday, Monday -> two different weeks


def _topk(tmp_path):
    path = tmp_path / "topk.parquet"
    rows = [("sasrec", 1, 10), ("sasrec", 1, 11), ("ease", 1, 12), ("ease", 2, 20)]
    pq.write_table(pa.table({
        "model": [r[0] for r in rows],
        "user_id": pa.array([r[1] for r in rows], pa.int64()),
        "app_id": pa.array([r[2] for r in rows], pa.int32()),
        "rank": pa.array([1] * len(rows), pa.int16()),
    }), path)
    return str(path)


def _events(spark):
    return spark.createDataFrame([
        (1, 10, True, D1),   # sasrec hit, ease miss
        (1, 12, True, D2),   # sasrec miss, ease hit
        (1, 11, False, D2),  # negative: not counted
        (2, 20, True, D2),   # user 2 only has ease -> ease hit
        (3, 10, True, D2),   # user 3 has no top-k: not counted
    ], "user_id long, app_id int, is_recommended boolean, date date")


def test_hitrate_partial_counts_per_model_and_week(spark, tmp_path):
    got = hitrate_partial(_events(spark), load_user_recs(spark, _topk(tmp_path))).collect()
    assert {(r.model, r.week, r.events, r.hits) for r in got} == {
        ("sasrec", dt.date(2022, 11, 14), 1, 1), ("ease", dt.date(2022, 11, 14), 1, 0),
        ("sasrec", D2, 1, 0), ("ease", D2, 2, 2),
    }


def test_hot_partial(spark):
    got = {(r.date, r.app_id): (r.reviews, r.positives) for r in hot_partial(_events(spark)).collect()}
    assert got[(D2, 10)] == (1, 1)
    assert got[(D2, 11)] == (1, 0)


def test_parse_kafka_value(spark):
    value = json.dumps({"user_id": 7, "app_id": 9, "is_recommended": True, "hours": 1.5,
                        "date": "2022-11-01", "sent_at": "2026-12-10T09:00:00.123Z"})
    row = parse(spark.createDataFrame([(bytearray(value.encode()),)], "value binary")).first()
    assert (row.user_id, row.app_id, row.is_recommended, row.date) == (7, 9, True, dt.date(2022, 11, 1))
    # PySpark hands back naive datetimes in the machine's local zone, so compare as an aware UTC instant
    sent_utc = row.sent_at.astimezone(dt.UTC)
    assert sent_utc == dt.datetime(2026, 12, 10, 9, 0, 0, 123000, tzinfo=dt.UTC)


def test_check_reference_sums_batches(tmp_path):
    for b, hits in [(0, 1), (1, 2)]:
        d = tmp_path / "hitrate" / f"batch_id={b:06d}"
        d.mkdir(parents=True)
        pq.write_table(pa.table({"week": [D2], "model": ["sasrec"], "events": [3], "hits": [hits]}), d / "p.parquet")
    totals = stream_totals(tmp_path / "hitrate")
    assert totals == {("sasrec", "2022-11-21"): (6, 3)}
    ref = {"models": {"sasrec": {"covered_positive_rows": 6, "hits": 3,
                                 "weekly": [{"week": "2022-11-21", "rows": 6, "hits": 3}]}}}
    assert compare(totals, ref) == []
    ref["models"]["sasrec"]["hits"] = 4
    assert len(compare(totals, ref)) == 1
