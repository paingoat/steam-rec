"""`colab download` of a .md file can return the Jupyter contents-API notebook (a Python dict repr, jupytext) instead
of the text. Turn such a file back into its markdown, in place; plain markdown is left untouched.

    python3 scripts/colab/md_from_download.py reports/benchmark_v4.md
"""

from __future__ import annotations

import ast
import sys
from pathlib import Path


def to_markdown(text: str) -> str | None:
    if not text.lstrip().startswith("{'nbformat'"):
        return None
    nb = ast.literal_eval(text)
    src = ["".join(c["source"]) if isinstance(c["source"], list) else c["source"] for c in nb["cells"]]
    return "\n\n".join(s.rstrip("\n") for s in src) + "\n"


def main() -> None:
    for f in map(Path, sys.argv[1:]):
        md = to_markdown(f.read_text(encoding="utf-8"))
        if md is not None:
            f.write_text(md, encoding="utf-8")
            print(f"{f}: notebook -> markdown ({len(md):,} chars)")


if __name__ == "__main__":
    main()
