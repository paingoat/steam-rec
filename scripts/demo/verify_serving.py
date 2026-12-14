"""(Chủ dự án) Kiểm tra serving bundle v4.1 trước khi đưa lên HF, và tính hit-rate tham chiếu trên file replay.

    scripts/local/guard.sh test -- uv run python scripts/demo/verify_serving.py data/inbox/serving/<run_id>-v41 \
        [--replay data/replay/replay_test.parquet] [--expect data/replay/stream_manifest.json]

Kiểm tra: SHA-256 theo manifest.json, schema, mỗi model đủ user (đúng tập users.parquet), rank 1..K không trùng game.
Hit-rate tham chiếu (giống verify_stream.py) cho mọi model, ghi vào manifest.json["reference_hit_rate"] và
models[m]["hit_rate"]. --expect: manifest cũ (5 hệ v4.1); các model chung phải ra đúng số hit cũ (gate hồi quy).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parent))
import verify_stream as vs


def load_model(d: Path, m: str, info: dict) -> pa.Table:
    """One system's top-K (schema checked); read one at a time so 15 systems x 2M rows never sit in memory together."""
    cols = {c: t for c, t in vs.COLUMNS.items() if c != "run_id"}
    t = pq.read_table(d / info["file"], read_dictionary=["model"])
    for c, typ in cols.items():
        got = t.schema.field(c).type
        if c == "model" and pa.types.is_dictionary(got):
            got = got.value_type
        if got != typ:
            raise SystemExit(f"{info['file']}: column {c} {got} != {typ}")
    if set(pc.unique(t["model"]).to_pylist()) != {m}:
        raise SystemExit(f"{info['file']}: model column is not {m!r}")
    return t.select(list(cols))


def check_model(t: pa.Table, m: str, info: dict, users: pa.Array, k: int) -> None:
    n_users = len(pc.unique(t["user_id"]))
    if t.num_rows != info["rows"] or n_users != info["users"] or n_users != len(users):
        raise SystemExit(f"{m}: rows/users {t.num_rows}/{n_users} != manifest {info['rows']}/{info['users']} "
                         f"(users.parquet {len(users)})")
    if not pc.all(pc.is_in(pc.unique(t["user_id"]), value_set=users)).as_py():
        raise SystemExit(f"{m}: user outside users.parquet")
    g = t.group_by("user_id").aggregate([("rank", "count"), ("rank", "count_distinct"), ("app_id", "count_distinct"),
                                         ("rank", "min"), ("rank", "max")])
    if not (pc.all(pc.equal(g["rank_count"], g["rank_count_distinct"])).as_py()
            and pc.all(pc.equal(g["rank_count"], g["app_id_count_distinct"])).as_py()
            and pc.min(g["rank_min"]).as_py() == 1 and pc.max(g["rank_max"]).as_py() <= k):
        raise SystemExit(f"{m}: duplicate rank/app or rank outside 1..{k}")
    print(f"{m:<18} users={n_users:,} rows={t.num_rows:,} (K={k})")


def regression(ref: dict, expect: Path) -> list[str]:
    old = json.loads(expect.read_text()).get("reference_hit_rate", {}).get("models", {})
    bad = []
    for m, o in old.items():
        n = ref["models"].get(m)
        if n is None:
            continue
        same = (n["hits"], n["covered_positive_rows"]) == (o["hits"], o["covered_positive_rows"])
        print(f"{'ok ' if same else 'BAD'} {m:<14} hits {n['hits']:,} (was {o['hits']:,}), "
              f"hit-rate {n['hit_rate']:.4f} (was {o['hit_rate']:.4f})")
        if not same:
            bad.append(m)
    return bad


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("dir", type=Path)
    ap.add_argument("--replay", type=Path, default=Path("data/replay/replay_test.parquet"))
    ap.add_argument("--expect", type=Path, help="older stream_manifest.json: common models must keep their hits")
    a = ap.parse_args()
    man_p = a.dir / "manifest.json"
    man = json.loads(man_p.read_text())
    vs.check_files(a.dir, man)
    users = pq.read_table(a.dir / "users.parquet")["user_id"].combine_chunks()
    if len(users) != man["n_users"] or len(pc.unique(users)) != len(users):
        raise SystemExit(f"users.parquet: {len(users)} rows (unique?) != manifest n_users {man['n_users']}")
    cat = pq.read_table(a.dir / "catalog.parquet")
    cold_ids = pc.filter(cat["app_id"], pc.invert(cat["indexed"]))
    replay = pq.read_table(a.replay, columns=["user_id", "app_id", "is_recommended", "date"])
    ref: dict = {}
    for m, info in man["models"].items():
        t = load_model(a.dir, m, info)
        check_model(t, m, info, users, int(man["k"]))
        r = vs.hit_rates(t, replay, cold_ids)
        ref = {**r, "models": {**ref.get("models", {}), **r["models"]}}
        del t
    for m, r in sorted(ref["models"].items(), key=lambda kv: -kv[1]["hit_rate"]):
        print(f"{m:<18} hit-rate {r['hit_rate']:.4f}  ({r['hits']:,}/{r['covered_positive_rows']:,} positive reviews,"
              f" {r['covered_users']:,} users, cold games {r['cold_hits']:,} hits)")
    rates = {m: r["hit_rate"] for m, r in ref["models"].items()}
    alias = {"als_spark": "als"}   # the orderings of verify_stream.sanity (sasrec > Spark ALS, ...)
    bad = vs.sanity({alias.get(m, m): r for m, r in rates.items()})
    if bad:
        raise SystemExit(f"{bad}: {rates}")
    if a.expect:
        changed = regression(ref, a.expect)
        if changed:
            raise SystemExit(f"hit-rate changed for {changed} vs {a.expect}")
    man["reference_hit_rate"] = {"replay_sha256": vs.sha256(a.replay), **ref}
    for m, r in ref["models"].items():
        man["models"][m]["hit_rate"] = r["hit_rate"]
    man_p.write_text(json.dumps(man, indent=2))
    print(f"ok: reference_hit_rate written to {man_p}")


if __name__ == "__main__":
    main()
