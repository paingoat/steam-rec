"""(Chủ dự án) Kiểm tra bộ file streaming trước khi đưa lên HF, và tính hit-rate tham chiếu trên file replay.

    scripts/local/guard.sh test -- uv run python scripts/demo/verify_stream.py data/inbox/stream/<run_id> \
        [--replay data/replay/replay_test.parquet]

Kiểm tra: SHA-256 theo stream_manifest.json, schema, mỗi mô hình đủ user và rank 1..K không trùng game.
Hit-rate tham chiếu = (số review tích cực có game nằm trong top-K của user) / (số review tích cực của user có top-K),
tính tổng và theo tuần (thứ Hai đầu tuần). Kết quả ghi vào stream_manifest.json["reference_hit_rate"]: stream job
của nhánh Kafka phải ra đúng các con số này khi phát lại toàn bộ file replay.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

COLUMNS = {"user_id": pa.int64(), "app_id": pa.int32(), "rank": pa.int16(), "model": pa.string(),
           "run_id": pa.string()}


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


def check_files(d: Path, man: dict) -> None:
    for name, info in man["files"].items():
        got = sha256(d / name)
        if got != info["sha256"]:
            raise SystemExit(f"{name}: sha256 {got} != manifest {info['sha256']}")
    print("sha256 ok:", ", ".join(man["files"]))


def check_topk(t: pa.Table, man: dict) -> None:
    for c, typ in COLUMNS.items():
        if t.schema.field(c).type != typ:
            raise SystemExit(f"column {c}: {t.schema.field(c).type} != {typ}")
    k = int(pc.max(t["rank"]).as_py())
    for m, info in man["models"].items():
        sub = t.filter(pc.equal(t["model"], m))
        users = len(pc.unique(sub["user_id"]))
        if sub.num_rows != info["rows"] or users != info["users"]:
            raise SystemExit(f"{m}: rows/users {sub.num_rows}/{users} != manifest {info['rows']}/{info['users']}")
        g = sub.group_by("user_id").aggregate([("rank", "count"), ("rank", "count_distinct"),
                                               ("app_id", "count_distinct"), ("rank", "min"), ("rank", "max")])
        if not (pc.all(pc.equal(g["rank_count"], g["rank_count_distinct"])).as_py()
                and pc.all(pc.equal(g["rank_count"], g["app_id_count_distinct"])).as_py()
                and pc.min(g["rank_min"]).as_py() == 1 and pc.max(g["rank_max"]).as_py() <= k):
            raise SystemExit(f"{m}: duplicate rank/app or rank outside 1..{k}")
        print(f"{m:<11} users={users:,} rows={sub.num_rows:,} (K={k})")


def hit_rates(t: pa.Table, replay: pa.Table) -> dict:
    pos = replay.filter(replay["is_recommended"]).select(["user_id", "app_id", "date"])
    week = pc.subtract(pos["date"].cast(pa.timestamp("s")),
                       pc.multiply(pc.cast(pc.day_of_week(pos["date"]), pa.int64()),
                                   pa.scalar(86400, pa.int64())).cast(pa.duration("s")))
    pos = pos.append_column("week", week.cast(pa.date32()))
    out = {"replay_rows": replay.num_rows, "positive_rows": pos.num_rows, "models": {}}
    for m in sorted(set(t["model"].to_pylist())):
        sub = t.filter(pc.equal(t["model"], m)).select(["user_id", "app_id"])
        cov = pos.filter(pc.is_in(pos["user_id"], value_set=pc.unique(sub["user_id"])))
        hit = cov.join(sub.append_column("hit", pa.array([1] * sub.num_rows, pa.int8())), ["user_id", "app_id"],
                       join_type="left outer")
        hit = hit.set_column(hit.schema.get_field_index("hit"), "hit", pc.fill_null(hit["hit"], 0))
        weeks = hit.group_by("week").aggregate([("hit", "sum"), ("hit", "count")]).sort_by("week")
        out["models"][m] = {
            "covered_positive_rows": cov.num_rows,
            "covered_users": len(pc.unique(cov["user_id"])),
            "hits": int(pc.sum(hit["hit"]).as_py() or 0),
            "hit_rate": round((pc.sum(hit["hit"]).as_py() or 0) / max(1, cov.num_rows), 6),
            "weekly": [{"week": str(w), "rows": int(n), "hits": int(h), "hit_rate": round(h / max(1, n), 6)}
                       for w, h, n in zip(weeks["week"].to_pylist(), weeks["hit_sum"].to_pylist(),
                                          weeks["hit_count"].to_pylist(), strict=True)],
        }
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("dir", type=Path)
    ap.add_argument("--replay", type=Path, default=Path("data/replay/replay_test.parquet"))
    a = ap.parse_args()
    man_p = a.dir / "stream_manifest.json"
    man = json.loads(man_p.read_text())
    check_files(a.dir, man)
    t = pq.read_table(a.dir / "topk_stream.parquet")
    check_topk(t, man)
    ref = hit_rates(t, pq.read_table(a.replay, columns=["user_id", "app_id", "is_recommended", "date"]))
    for m, r in ref["models"].items():
        print(f"{m:<11} hit-rate {r['hit_rate']:.4f}  ({r['hits']:,}/{r['covered_positive_rows']:,} positive reviews,"
              f" {r['covered_users']:,} users)")
    rates = {m: r["hit_rate"] for m, r in ref["models"].items()}
    if min(rates.values()) <= 0:
        raise SystemExit(f"a model has zero hit-rate: {rates}")
    if "sasrec" in rates and "als" in rates and rates["sasrec"] <= rates["als"]:
        raise SystemExit(f"sasrec <= als on the replay: {rates}")
    man["reference_hit_rate"] = {"replay_sha256": sha256(a.replay), **ref}
    man_p.write_text(json.dumps(man, indent=2))
    print(f"ok: reference_hit_rate written to {man_p}")


if __name__ == "__main__":
    main()
