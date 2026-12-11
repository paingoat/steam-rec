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
        print(f"{m:<14} users={users:,} rows={sub.num_rows:,} (K={k})")


def hit_rates(t: pa.Table, replay: pa.Table, cold_ids: pa.Array | None = None) -> dict:
    """cold_ids (v4.1 exports): app_ids outside the CF index; their hits are also counted apart (`cold_hits`)."""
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
        cold = {}
        if cold_ids is not None:
            is_cold = pc.is_in(hit["app_id"], value_set=cold_ids)
            cold = {"cold_hits": int(pc.sum(pc.if_else(is_cold, hit["hit"], pa.scalar(0, pa.int8()))).as_py() or 0),
                    "cold_rows": int(pc.sum(is_cold.cast(pa.int64())).as_py() or 0)}
        weeks = hit.group_by("week").aggregate([("hit", "sum"), ("hit", "count")]).sort_by("week")
        out["models"][m] = {
            "covered_positive_rows": cov.num_rows,
            "covered_users": len(pc.unique(cov["user_id"])),
            "hits": int(pc.sum(hit["hit"]).as_py() or 0),
            "hit_rate": round((pc.sum(hit["hit"]).as_py() or 0) / max(1, cov.num_rows), 6),
            **cold,
            "weekly": [{"week": str(w), "rows": int(n), "hits": int(h), "hit_rate": round(h / max(1, n), 6)}
                       for w, h, n in zip(weeks["week"].to_pylist(), weeks["hit_sum"].to_pylist(),
                                          weeks["hit_count"].to_pylist(), strict=True)],
        }
    return out


def sanity(rates: dict[str, float]) -> str | None:
    """Orderings every export must keep (only checked when both models are present). pop_recent_ext is not
    ordered against sasrec: it recommends cold games, which the CF models cannot (v4 offline full: 0.0842 > 0.0833)."""
    if min(rates.values()) <= 0:
        return "a model has zero hit-rate"
    for hi, lo in (("sasrec", "als"), ("sasrec", "pop_recent"), ("sasrec", "ease"), ("h1", "ease")):
        if hi in rates and lo in rates and rates[hi] <= rates[lo]:
            return f"{hi} <= {lo} on the replay"
    return None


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
    cat = pq.read_table(a.dir / "catalog.parquet")
    cold_ids = (pc.filter(cat["app_id"], pc.invert(cat["indexed"])) if "indexed" in cat.column_names else None)
    ref = hit_rates(t, pq.read_table(a.replay, columns=["user_id", "app_id", "is_recommended", "date"]), cold_ids)
    for m, r in ref["models"].items():
        cold = f", cold games {r['cold_hits']:,} hits" if "cold_hits" in r else ""
        print(f"{m:<14} hit-rate {r['hit_rate']:.4f}  ({r['hits']:,}/{r['covered_positive_rows']:,} positive reviews,"
              f" {r['covered_users']:,} users{cold})")
    rates = {m: r["hit_rate"] for m, r in ref["models"].items()}
    bad = sanity(rates)
    if bad:
        raise SystemExit(f"{bad}: {rates}")
    man["reference_hit_rate"] = {"replay_sha256": sha256(a.replay), **ref}
    man_p.write_text(json.dumps(man, indent=2))
    print(f"ok: reference_hit_rate written to {man_p}")


if __name__ == "__main__":
    main()
