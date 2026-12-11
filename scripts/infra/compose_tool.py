"""Helpers for scripts/infra/*.sh (stdlib only, runs on the host python3).

  secrets   create/complete infra/.env without printing any value (SILO keys from infra/silo/.env if present)
  memcheck  sum mem_limit of the services that `up` would start (not already running) vs MemAvailable
"""

from __future__ import annotations

import json
import re
import secrets
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENV = ROOT / "infra" / ".env"
RESERVE_MB = 256  # mem_limits are already upper bounds (measured use is ~15-25% below)
UNITS = {"": 1, "b": 1, "k": 2**10, "kb": 2**10, "m": 2**20, "mb": 2**20, "g": 2**30, "gb": 2**30}


def to_bytes(v: str | int) -> int:
    m = re.fullmatch(r"\s*(\d+(?:\.\d+)?)\s*([a-zA-Z]*)\s*", str(v))
    if not m:
        raise ValueError(f"bad size {v!r}")
    return int(float(m.group(1)) * UNITS[m.group(2).lower()])


def read_env(p: Path) -> dict[str, str]:
    out = {}
    for ln in p.read_text().splitlines() if p.exists() else []:
        ln = ln.split("#", 1)[0].strip() if not ln.lstrip().startswith("#") else ""
        if "=" in ln:
            k, v = ln.split("=", 1)
            out[k.strip()] = v.strip()
    return out


def cmd_secrets() -> None:
    have = read_env(ENV)
    old_silo = read_env(ROOT / "infra" / "silo" / ".env")
    want = {
        "MINIO_ROOT_USER": old_silo.get("MINIO_ROOT_USER") or "steamrec",
        "MINIO_ROOT_PASSWORD": old_silo.get("MINIO_ROOT_PASSWORD") or secrets.token_urlsafe(24),
        "AIRFLOW_DB_PASSWORD": secrets.token_urlsafe(18),
        "AIRFLOW_JWT_SECRET": secrets.token_hex(32),
        "AIRFLOW_ADMIN_PASSWORD": secrets.token_urlsafe(12),
    }
    missing = {k: v for k, v in want.items() if not have.get(k)}
    if missing:
        ENV.touch(mode=0o600)
        with ENV.open("a") as f:
            f.writelines(f"{k}={v}\n" for k, v in missing.items())
        ENV.chmod(0o600)
        print(f"infra/.env: added {', '.join(missing)} (values not shown; Airflow login: admin / "
              "AIRFLOW_ADMIN_PASSWORD)")
    host_env = ROOT / ".env"  # S3_* for commands run on the host (uv run steam-rec ...): same keys as SILO
    if not host_env.exists():
        e = read_env(ENV)
        host_env.write_text(f"S3_ENDPOINT=http://127.0.0.1:9000\nS3_ACCESS_KEY={e['MINIO_ROOT_USER']}\n"
                            f"S3_SECRET_KEY={e['MINIO_ROOT_PASSWORD']}\nS3_BUCKET=steam-rec\n")
        host_env.chmod(0o600)
        print(".env: created from infra/.env (values not shown)")


def compose(*args: str, env_file: str) -> str:
    base = ["docker", "compose", "-f", str(ROOT / "infra" / "compose.yaml"),
            "--env-file", str(ENV), "--env-file", env_file]
    return subprocess.run(base + list(args), check=True, capture_output=True, text=True).stdout


def cmd_memcheck(env_file: str, profiles: list[str], extra_service: str | None = None) -> None:
    prof = [a for p in profiles for a in ("--profile", p)]
    cfg = json.loads(compose(*prof, "config", "--format", "json", env_file=env_file))
    running = {ln.strip() for ln in subprocess.run(["docker", "ps", "--format", "{{.Names}}"], check=True,
                                                    capture_output=True, text=True).stdout.splitlines()}
    rows = []
    for name, svc in sorted(cfg["services"].items()):
        if extra_service and name != extra_service:
            continue
        cname = svc.get("container_name", name)
        if "mem_limit" not in svc:
            sys.exit(f"service {name} has no mem_limit: every service must have one")
        rows.append((name, to_bytes(svc["mem_limit"]), cname in running))
    need = sum(b for _, b, run in rows if not run)
    avail = next(int(ln.split()[1]) * 1024 for ln in Path("/proc/meminfo").read_text().splitlines() if ln.startswith("MemAvailable:"))
    for name, b, run in rows:
        print(f"  {name:16s} {b / 2**20:7.0f} MiB{'  (running)' if run else ''}")
    print(f"  need {need / 2**20:.0f} MiB + reserve {RESERVE_MB} MiB, MemAvailable {avail / 2**20:.0f} MiB")
    if need + RESERVE_MB * 2**20 > avail:
        sys.exit("refusing to start: not enough free RAM (close apps, or start fewer profiles; see docs/infra.md)")


if __name__ == "__main__":
    if sys.argv[1] == "secrets":
        cmd_secrets()
    elif sys.argv[1] == "memcheck":  # memcheck <env-file> [--service NAME] profiles...
        args = sys.argv[3:]
        svc = None
        if args[:1] == ["--service"]:
            svc, args = args[1], args[2:]
        cmd_memcheck(sys.argv[2], args, svc)
