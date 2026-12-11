import sys
from pathlib import Path

# `streaming/` lives at the repo root, outside the installed package.
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
