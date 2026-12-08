"""infra/.env.local and infra/.env.vps: every JVM heap (+ Python workers) must fit below its container mem_limit,
and every compose service has mem_limit == memswap_limit (no host swap). No Docker needed."""

import importlib.util
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("compose_tool", ROOT / "scripts/infra/compose_tool.py")
ct = importlib.util.module_from_spec(spec)
spec.loader.exec_module(ct)
MiB = 2**20


def off_heap(heap: int) -> int:  # JVM metaspace/direct buffers/threads (measured ~250m on a 512m executor)
    return max(heap // 10, 256 * MiB)


DAEMON_EXTRA = 96 * MiB  # RSS of a Spark daemon above its heap


@pytest.fixture(params=["infra/.env.local", "infra/.env.vps"])
def sizes(request):
    env = ct.read_env(ROOT / request.param)
    return {k: ct.to_bytes(v) for k, v in env.items() if k.endswith(("_MEM_LIMIT", "_MEMORY", "_BUDGET"))} | {
        "cores": int(env["SPARK_WORKER_CORES"]), "exec_cores": int(env["STEAM_REC_EXECUTOR_CORES"])}


def test_worker_fits(sizes):
    s = sizes
    ex = s["STEAM_REC_EXECUTOR_MEMORY"]
    assert ex >= 450 * MiB and s["STEAM_REC_DRIVER_MEMORY"] >= 450 * MiB, "Spark refuses heaps < 450m"
    assert ex <= s["SPARK_WORKER_MEMORY"], "executor heap must fit in what the worker offers"
    assert s["exec_cores"] <= s["cores"]
    used = s["SPARK_DAEMON_MEMORY"] + DAEMON_EXTRA + ex + off_heap(ex) + s["PYTHON_WORKER_BUDGET"] * s["exec_cores"]
    assert used < s["SPARK_WORKER_MEM_LIMIT"], f"worker needs {used / MiB:.0f} MiB"


def test_master_and_drivers_fit(sizes):
    s = sizes
    assert s["SPARK_DAEMON_MEMORY"] + DAEMON_EXTRA < s["SPARK_MASTER_MEM_LIMIT"]
    drv = s["STEAM_REC_DRIVER_MEMORY"] + off_heap(s["STEAM_REC_DRIVER_MEMORY"]) + 192 * MiB  # + Python driver
    assert drv < s["SPARK_CLIENT_MEM_LIMIT"]
    assert drv + 1024 * MiB <= s["AIRFLOW_MEM_LIMIT"], "Airflow components need ~1 GiB next to the driver"


def test_every_service_has_mem_limit_without_swap():
    services = yaml.safe_load((ROOT / "infra/compose.yaml").read_text())["services"]
    for name, svc in services.items():
        assert "mem_limit" in svc and svc["mem_limit"] == svc["memswap_limit"], name


def test_ports_bound_to_localhost():
    services = yaml.safe_load((ROOT / "infra/compose.yaml").read_text())["services"]
    for name, svc in services.items():
        for p in svc.get("ports", []):
            assert p.startswith("127.0.0.1:"), (name, p)


def test_to_bytes():
    assert ct.to_bytes("448m") == 448 * MiB and ct.to_bytes("1g") == 1024 * MiB and ct.to_bytes(1024) == 1024


def test_dag_imports():
    pytest.importorskip("airflow")
    spec = importlib.util.spec_from_file_location("dag", ROOT / "infra/airflow/dags/steam_rec_pipeline.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert [t.task_id for t in mod.dag.tasks] == ["ingest", "silver", "gold", "train", "evaluate", "recommend"]
