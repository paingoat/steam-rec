"""Tải serving bundle v4.1 (web, CLI demo, Kafka) từ HF dataset public, không cần token, rồi kiểm tra SHA-256.

    uv run --with huggingface_hub python scripts/demo/fetch_serving.py          # -> data/serving/v4.1/ + data/replay/

data/serving/v4.1/
  manifest.json          version, run_id, protocol, registry các model (nhãn, nhóm, mô tả, ndcg, hit-rate tham chiếu)
  users.parquet          100k user có top-K (thứ tự chung)
  topk/<model>.parquet   top-20 tính sẵn của từng hệ (user_id, app_id, rank, model), nạp lười từng model
  catalog.parquet        46.418 game (catalog mở rộng, cột indexed, item_idx, genres)
  cb_x_tag.npz, cb_tag_idf.npy, cb_tag_vocab.json   CB tag (cold-start theo tag, game tương tự)
  popularity.parquet     pop_all, pop_30d (fallback cho user mới)
data/replay/replay_test.parquet (+ replay_manifest.json): review giai đoạn test cho producer Kafka (--no-replay để bỏ).
Chạy lại là an toàn: file đã có và đúng SHA thì không tải lại; file topk/ của hệ đã bị bỏ khỏi manifest thì xoá
(stream_job đọc cả thư mục topk/).
"""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

from huggingface_hub import hf_hub_download

HF_REPO = "paingoat/steam-rec-demo"
PREFIX = "serving/v4.1"


def sha256(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for b in iter(lambda: f.read(1 << 22), b""):
            h.update(b)
    return h.hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", type=Path, default=Path("data"), help="thư mục gốc; bundle ở <out>/serving/v4.1/")
    ap.add_argument("--no-replay", action="store_true", help="không tải replay_test.parquet (chỉ cần cho Kafka)")
    a = ap.parse_args()
    get = lambda f: Path(hf_hub_download(HF_REPO, f, repo_type="dataset", local_dir=a.out))
    man = json.loads(get(f"{PREFIX}/manifest.json").read_text())
    want = {f"{PREFIX}/{f}": i["sha256"] for f, i in man["files"].items()}
    if not a.no_replay:
        rm = json.loads(get("replay/replay_manifest.json").read_text())
        want[f"replay/{rm['file']}"] = rm["sha256"]
    for f, sha in want.items():
        got = sha256(get(f))
        if got != sha:
            raise SystemExit(f"{f}: sha256 {got} != manifest {sha} (xoá file và chạy lại)")
        print(f"ok  {a.out / f}")
    for p in sorted((a.out / PREFIX / "topk").glob("*.parquet")):
        if f"topk/{p.name}" not in man["files"]:
            p.unlink()
            print(f"removed  {p} (not in the manifest)")
    print(f"{man['version']} run {man['run_id']}: {len(man['models'])} models, default {man['default_model']}")


if __name__ == "__main__":
    main()
