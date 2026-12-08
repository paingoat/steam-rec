# Prints the phase status file (used as a "waiter": queued behind a running cell, it returns when that cell ends).
import json
import os
from pathlib import Path

p = Path("/content/work/status") / f"{os.environ.get('PHASE', '')}.json"
print("STATUS " + (p.read_text() if p.exists() else json.dumps({"state": "missing"})))
print("DRIVE " + str(Path("/content/drive/MyDrive").is_dir()))
