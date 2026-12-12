"""Tải dữ liệu cho nhánh streaming (Kafka) từ HF dataset public, không cần token, rồi kiểm tra SHA-256.

    uv run --with huggingface_hub python scripts/demo/fetch_stream.py          # -> data/replay/

data/replay/
  replay_test.parquet    review giai đoạn test (>= 2022-11-01), để producer phát lại
  topk_stream.parquet    top-20 tính sẵn cho 100k user của 5 hệ v4.1 (h1, h1_new_hot, sasrec, ease, pop_recent_ext)
  catalog.parquet        app_id -> tên game, tags, giá, indexed (False = game lạnh ngoài index CF)
  *_manifest.json        SHA-256, số dòng, hit-rate tham chiếu (stream_manifest.json["reference_hit_rate"])
Chạy lại là an toàn: file đã có và đúng SHA thì không tải lại.
Demo / web (steam_rec.serving.demo.Demo) cũng đọc topk_stream.parquet + catalog.parquet ở đây (hệ mặc định h1).
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from huggingface_hub import hf_hub_download

HF_REPO = "paingoat/steam-rec-demo"


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=Path("data"), help="thư mục gốc; file nằm ở <out>/replay/")
    a = ap.parse_args()
    get = lambda f: Path(hf_hub_download(HF_REPO, f"replay/{f}", repo_type="dataset", local_dir=a.out))
    replay_man = json.loads(get("replay_manifest.json").read_text())
    stream_man = json.loads(get("stream_manifest.json").read_text())
    want = {replay_man["file"]: replay_man["sha256"], **{f: i["sha256"] for f, i in stream_man["files"].items()}}
    for f, sha in want.items():
        got = sha256(get(f))
        if got != sha:
            raise SystemExit(f"{f}: sha256 {got} != manifest {sha} (xoá file và chạy lại)")
        print(f"ok  {a.out / 'replay' / f}")
    print(f"run {stream_man['run_id']}, models: {', '.join(stream_man['models'])}")


if __name__ == "__main__":
    main()
