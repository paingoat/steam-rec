import datetime as dt
import json

import pyarrow as pa
import pyarrow.parquet as pq

from streaming.producer import iter_rows, load_events, paced, to_message


def _apps(table):
    return [r["app_id"] for r in iter_rows(table, batch=3)]


def _replay(tmp_path):
    path = tmp_path / "replay.parquet"
    pq.write_table(pa.table({
        "user_id": pa.array([3, 1, 2, 1], pa.int64()),
        "app_id": pa.array([30, 10, 20, 11], pa.int32()),
        "is_recommended": [True, False, True, True],
        "hours": pa.array([175.1, 0.7, 2.0, 5.5], pa.float32()),
        "date": [dt.date(2022, 11, 2), dt.date(2022, 11, 1), dt.date(2022, 11, 1), dt.date(2022, 11, 3)],
    }), path)
    return path


def test_load_events_sorted_stable_filtered_limited(tmp_path):
    path = _replay(tmp_path)
    assert _apps(load_events(path)) == [10, 20, 30, 11]
    assert _apps(load_events(path, start_date=dt.date(2022, 11, 2))) == [30, 11]
    assert _apps(load_events(path, limit=2)) == [10, 20]


def test_to_message_schema(tmp_path):
    row = list(iter_rows(load_events(_replay(tmp_path))))[2]
    key, value = to_message(row, dt.datetime(2026, 12, 10, 9, 0, 0, 123456, tzinfo=dt.UTC))
    assert key == "3"
    assert json.loads(value) == {"user_id": 3, "app_id": 30, "is_recommended": True, "hours": 175.1,
                                 "date": "2022-11-02", "sent_at": "2026-12-10T09:00:00.123Z"}


def test_paced_yields_all_without_limit():
    assert list(paced(5, rate=0, chunk=2)) == [0, 1, 2, 3, 4]
