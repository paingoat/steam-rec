from __future__ import annotations

import os

from steam_rec.common.config import Config, is_uri, s3_settings


def _env_or(name: str, value):
    v = os.environ.get(name)
    return v if v not in (None, "") else value


def spark_conf(cfg: Config) -> dict[str, str]:
    """All SparkSession settings except master/appName. Pure (no side effects) so it can be unit-tested.

    local[*] runs (env local / colab) get exactly the settings they always had; the executor/driver-network keys are
    only added when configured (env "cluster": Spark standalone in Docker, see docs/infra.md)."""
    sc = cfg.spark
    local_dir = sc.local_dir if is_uri(sc.local_dir) else str(cfg.resolve_path(sc.local_dir))
    conf = {
        "spark.driver.memory": os.environ.get("STEAM_REC_DRIVER_MEMORY", sc.driver_memory),
        "spark.sql.shuffle.partitions": os.environ.get("STEAM_REC_SHUFFLE_PARTITIONS", str(sc.shuffle_partitions)),
        "spark.local.dir": local_dir,
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.adaptive.enabled": "true",
        "spark.ui.showConsoleProgress": "false",
        "spark.sql.parquet.compression.codec": "zstd",
        "spark.cleaner.referenceTracking.cleanCheckpoints": "true",
    }
    # Spark standalone: heap sizes come from infra/.env.<local|vps> through these env vars (compose passes them).
    # No spark.executor.pyspark.memory: Spark enforces it as RLIMIT_AS (virtual memory) and `import pandas` alone
    # then fails with MemoryError; Python workers are bounded by the container mem_limit instead.
    optional = {
        "spark.executor.memory": _env_or("STEAM_REC_EXECUTOR_MEMORY", sc.executor_memory),
        "spark.executor.cores": _env_or("STEAM_REC_EXECUTOR_CORES", sc.executor_cores),
        "spark.jars.ivy": os.environ.get("SPARK_JARS_IVY"),
    }
    if os.environ.get("SPARK_DRIVER_HOST"):  # driver inside a container: executors connect back by hostname
        optional["spark.driver.host"] = os.environ["SPARK_DRIVER_HOST"]
        optional["spark.driver.bindAddress"] = "0.0.0.0"
    conf.update({k: str(v) for k, v in optional.items() if v not in (None, "")})
    if cfg.storage.backend == "s3":
        s = s3_settings()
        if os.environ.get("STEAM_REC_S3A_JARS_IN_IMAGE") != "1":  # Docker image already has them in pyspark/jars
            conf["spark.jars.packages"] = f"org.apache.hadoop:hadoop-aws:{sc.hadoop_aws_version}"
        conf.update({
            "spark.hadoop.fs.s3a.endpoint": s["endpoint"],
            "spark.hadoop.fs.s3a.access.key": s["access_key"],
            "spark.hadoop.fs.s3a.secret.key": s["secret_key"],
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": str(s["endpoint"].startswith("https")).lower(),
            "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
            "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        })
    conf.update(sc.extra)
    return conf


def get_spark(cfg: Config, app_name: str = "steam-rec"):
    from pyspark.sql import SparkSession

    sc = cfg.spark
    if not is_uri(sc.local_dir):
        cfg.resolve_path(sc.local_dir).mkdir(parents=True, exist_ok=True)
    os.environ.setdefault("PYSPARK_PYTHON", os.sys.executable)
    b = SparkSession.builder.master(os.environ.get("STEAM_REC_SPARK_MASTER", sc.master)).appName(app_name)
    for k, v in spark_conf(cfg).items():
        b = b.config(k, v)
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if is_uri(sc.checkpoint_dir):  # shared storage (s3a://) for a multi-node cluster: nothing to create locally
        ckpt = sc.checkpoint_dir
    else:
        p = cfg.resolve_path(sc.checkpoint_dir)
        p.mkdir(parents=True, exist_ok=True)
        ckpt = str(p)
    spark.sparkContext.setCheckpointDir(ckpt)
    return spark
