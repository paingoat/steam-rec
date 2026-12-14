"""(Chủ dự án) Đưa serving bundle v4.1 (đã qua verify_serving.py) lên HF dataset public.

    conda run -n research python scripts/demo/publish_serving.py data/inbox/serving/<run_id>-v41   # cần HF token ghi

Upload vào `serving/v4.1/` của paingoat/steam-rec-demo: manifest.json và mọi file trong manifest["files"].
Web, CLI demo và Kafka tải về bằng scripts/demo/fetch_serving.py (không cần token).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from huggingface_hub import HfApi

HF_REPO = "paingoat/steam-rec-demo"
PREFIX = "serving/v4.1"


def main() -> None:
    src = Path(sys.argv[1])
    man = json.loads((src / "manifest.json").read_text())
    if "reference_hit_rate" not in man:
        raise SystemExit("run scripts/demo/verify_serving.py first (manifest has no reference_hit_rate)")
    HfApi().upload_folder(repo_id=HF_REPO, repo_type="dataset", folder_path=str(src), path_in_repo=PREFIX,
                          allow_patterns=["manifest.json", *man["files"]],
                          commit_message=f"Serving bundle {man['version']} ({len(man['models'])} models) {man['run_id']}")
    print(f"https://huggingface.co/datasets/{HF_REPO}/tree/main/{PREFIX}")


if __name__ == "__main__":
    main()
