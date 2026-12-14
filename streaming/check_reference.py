"""Compare the stream job's hit-rate with the reference answer (docs/streaming-kafka.md, section 4).

    uv run python -m streaming.check_reference

Sums data/stream/hitrate/batch_id=*/ and checks every model's total and weekly `hits` / `events` against
data/replay/stream_manifest.json["reference_hit_rate"]. Exit code 1 on any mismatch. Only meaningful after the
whole replay went through the topic exactly once.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import pyarrow.dataset as ds

HITRATE = Path("data/stream/hitrate")
# serving bundle v4.1 when fetched (scripts/demo/fetch_serving.py), else the older data/replay layout
SERVING_MANIFEST = Path("data/serving/v4.1/manifest.json")
MANIFEST = SERVING_MANIFEST if SERVING_MANIFEST.exists() else Path("data/replay/stream_manifest.json")


def stream_totals(path: Path) -> dict[tuple[str, str], tuple[int, int]]:
    """{(model, week ISO date): (events, hits)} summed over all batches."""
    t = ds.dataset(path, format="parquet", partitioning="hive").to_table(columns=["week", "model", "events", "hits"])
    g = t.group_by(["model", "week"]).aggregate([("events", "sum"), ("hits", "sum")])
    return {(m, w.isoformat()): (e, h) for m, w, e, h in zip(
        g["model"].to_pylist(), g["week"].to_pylist(), g["events_sum"].to_pylist(), g["hits_sum"].to_pylist(),
        strict=True)}


def compare(totals: dict[tuple[str, str], tuple[int, int]], reference: dict) -> list[str]:
    """Human-readable mismatches; empty list = exact match."""
    bad = []
    for model, ref in reference["models"].items():
        rows = {k[1]: v for k, v in totals.items() if k[0] == model}
        got = (sum(e for e, _ in rows.values()), sum(h for _, h in rows.values()))
        if got != (ref["covered_positive_rows"], ref["hits"]):
            bad.append(f"{model}: events/hits {got} != {(ref['covered_positive_rows'], ref['hits'])}")
        for w in ref["weekly"]:
            if rows.get(w["week"], (0, 0)) != (w["rows"], w["hits"]):
                bad.append(f"{model} week {w['week']}: {rows.get(w['week'], (0, 0))} != {(w['rows'], w['hits'])}")
    extra = {m for m, _ in totals} - set(reference["models"])
    bad += [f"unexpected model in stream output: {m}" for m in sorted(extra)]
    return bad


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--hitrate", type=Path, default=HITRATE)
    ap.add_argument("--manifest", type=Path, default=MANIFEST)
    args = ap.parse_args(argv)

    reference = json.loads(args.manifest.read_text(encoding="utf-8"))["reference_hit_rate"]
    totals = stream_totals(args.hitrate)
    print(f"{'model':<11}{'events':>9}{'hits':>8}{'hit-rate':>10}   reference")
    for model, ref in sorted(reference["models"].items(), key=lambda kv: -kv[1]["hit_rate"]):
        e = sum(v[0] for k, v in totals.items() if k[0] == model)
        h = sum(v[1] for k, v in totals.items() if k[0] == model)
        print(f"{model:<11}{e:>9,}{h:>8,}{h / max(e, 1):>10.4f}   {ref['covered_positive_rows']:,} / "
              f"{ref['hits']:,} / {ref['hit_rate']:.4f}")
    bad = compare(totals, reference)
    if bad:
        print(f"MISMATCH ({len(bad)}):", *bad[:20], sep="\n  ")
        raise SystemExit(1)
    print("OK: exact match with reference_hit_rate (all models, all weeks)")


if __name__ == "__main__":
    main()
