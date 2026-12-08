"""(Chủ dự án) Đưa bộ file streaming (đã qua verify_stream.py) lên HF dataset public, cạnh file replay.

    uv run --with huggingface_hub python scripts/demo/publish_stream.py data/inbox/stream/<run_id>   # cần HF token ghi

Upload vào `replay/` của paingoat/steam-rec-demo: topk_stream.parquet, catalog.parquet, stream_manifest.json.
Đồng nghiệp tải về bằng scripts/demo/fetch_stream.py (không cần token).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from huggingface_hub import HfApi

HF_REPO = "paingoat/steam-rec-demo"
FILES = ["topk_stream.parquet", "catalog.parquet", "stream_manifest.json"]


def main() -> None:
    src = Path(sys.argv[1])
    man = json.loads((src / "stream_manifest.json").read_text())
    if "reference_hit_rate" not in man:
        raise SystemExit("run scripts/demo/verify_stream.py first (manifest has no reference_hit_rate)")
    HfApi().upload_folder(repo_id=HF_REPO, repo_type="dataset", folder_path=str(src), path_in_repo="replay",
                          allow_patterns=FILES, commit_message=f"Add stream top-K {man['run_id']}")
    print(f"https://huggingface.co/datasets/{HF_REPO}/tree/main/replay")


if __name__ == "__main__":
    main()
