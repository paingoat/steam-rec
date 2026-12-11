"""Env "cluster" (Spark standalone in Docker) must not change the existing envs (colab, local, demo)."""

import json
from pathlib import Path

import pytest
from typer.testing import CliRunner

from steam_rec.cli import app
from steam_rec.common.config import is_uri, load_config
from steam_rec.common.spark import spark_conf
from steam_rec.ingestion.fixture import FILES, make_fixture

SNAP = json.loads((Path(__file__).parent / "snapshots" / "config_snapshot.json").read_text())
NEW_SPARK_FIELDS = {"executor_memory": None, "executor_cores": None, "extra": {}}
CLUSTER_ENV = ["STEAM_REC_EXECUTOR_MEMORY", "STEAM_REC_EXECUTOR_CORES",
               "SPARK_JARS_IVY", "SPARK_DRIVER_HOST", "STEAM_REC_S3A_JARS_IN_IMAGE", "STEAM_REC_DRIVER_MEMORY", "STEAM_REC_SHUFFLE_PARTITIONS"]


@pytest.fixture
def clean_env(monkeypatch):
    for k in CLUSTER_ENV:
        monkeypatch.delenv(k, raising=False)


@pytest.mark.parametrize("key", sorted(SNAP))
def test_existing_envs_unchanged(key):
    """Snapshot taken on main before the cluster work: only the new optional fields (all unset) may appear."""
    env, scale = key.split("/")
    got = load_config(env, scale).model_dump(mode="json")
    for k, v in NEW_SPARK_FIELDS.items():
        assert got["spark"].pop(k) == v
    assert got == SNAP[key]


def test_colab_spark_conf_same_keys_as_before(clean_env):
    """Exactly the .config() calls the old get_spark made for a local-backend run, nothing cluster-specific."""
    cfg = load_config("colab", "full")
    conf = spark_conf(cfg)
    assert set(conf) == {"spark.driver.memory", "spark.sql.shuffle.partitions", "spark.local.dir",
                         "spark.sql.session.timeZone", "spark.sql.adaptive.enabled", "spark.ui.showConsoleProgress",
                         "spark.sql.parquet.compression.codec", "spark.cleaner.referenceTracking.cleanCheckpoints"}
    assert conf["spark.driver.memory"] == "9g" and conf["spark.local.dir"] == "/content/work/spark-tmp"
    assert cfg.spark.master == "local[*]"


def test_cluster_config(clean_env, monkeypatch):
    monkeypatch.setenv("S3_ENDPOINT", "http://silo:9000")
    cfg = load_config("cluster", "fixture")
    assert cfg.execution == "cluster" and cfg.storage.backend == "s3"
    assert cfg.spark.master == "spark://spark-master:7077"
    assert cfg.storage.bucket == "steam-rec-cluster" != load_config("local").storage.bucket
    assert cfg.spark.checkpoint_dir.startswith("s3a://steam-rec-cluster/")
    assert is_uri(cfg.spark.checkpoint_dir) and not is_uri(cfg.spark.local_dir)
    conf = spark_conf(cfg)
    assert conf["spark.executor.memory"] == "512m" and conf["spark.executor.cores"] == "1"
    assert "spark.executor.pyspark.memory" not in conf  # RLIMIT_AS breaks `import pandas` (MemoryError)
    assert conf["spark.local.dir"] == "/tmp/spark-local"  # absolute: not re-rooted under the repo
    assert conf["spark.hadoop.fs.s3a.endpoint"] == "http://silo:9000"
    assert "spark.driver.host" not in conf
    assert conf["spark.jars.packages"] == "org.apache.hadoop:hadoop-aws:3.4.1"
    monkeypatch.setenv("STEAM_REC_S3A_JARS_IN_IMAGE", "1")
    assert "spark.jars.packages" not in spark_conf(cfg)
    # sizes from infra/.env.<local|vps> override the yaml; driver hostname comes from the container
    monkeypatch.setenv("STEAM_REC_EXECUTOR_MEMORY", "4g")
    monkeypatch.setenv("SPARK_DRIVER_HOST", "airflow")
    conf = spark_conf(cfg)
    assert conf["spark.executor.memory"] == "4g"
    assert conf["spark.driver.host"] == "airflow" and conf["spark.driver.bindAddress"] == "0.0.0.0"


def test_fixture_scale():
    cfg = load_config("cluster", "fixture")
    assert cfg.scale.name == "fixture" and cfg.scale.max_recommendations is None
    assert cfg.eval.max_eval_users == 300


@pytest.mark.parametrize("scale", ["dev", "full"])
def test_cli_blocks_heavy_cluster_runs(scale, monkeypatch):
    monkeypatch.delenv("STEAM_REC_ALLOW_CLUSTER_HEAVY", raising=False)
    r = CliRunner().invoke(app, ["run", "silver", "--env", "cluster", "--scale", scale])
    assert r.exit_code != 0 and "STEAM_REC_ALLOW_CLUSTER_HEAVY" in r.output


def test_make_fixture_deterministic_and_covers_split(tmp_path):
    a = make_fixture(tmp_path / "a", n_users=200, n_items=50)
    make_fixture(tmp_path / "b", n_users=200, n_items=50)
    for f in FILES:
        assert (tmp_path / "a" / f).read_bytes() == (tmp_path / "b" / f).read_bytes()
    lines = (tmp_path / "a" / "recommendations.csv").read_text().splitlines()[1:]
    assert len(lines) == a["reviews"]
    dates = [ln.split(",")[3] for ln in lines]
    split = load_config("cluster", "fixture").split
    t_val, t_test = str(split.t_val), str(split.t_test)
    assert min(dates) < t_val <= t_test < max(dates)
    assert any(t_val <= d < t_test for d in dates) and any(d >= t_test for d in dates)
