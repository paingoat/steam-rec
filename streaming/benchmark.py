"""Benchmark the stream at several producer rates (docs/streaming-kafka.md, section 5, task 5).

    docker compose -f infra/stream/docker-compose.yml up -d
    uv run --group stream python -m streaming.benchmark --rates 100,1000,5000 --seconds 90

For each rate: recreate topic `steam.bench` (so steam.reviews and data/stream/ are left alone), start stream_job
in continuous mode on it (output in the container, metrics copied to data/bench/r<rate>/), replay `rate * seconds` reviews with the producer, sample
`docker stats` of the job and Kafka, wait until every review has been processed, then stop the job.
Results go to data/bench/results.json and a Markdown table on stdout.

Latency per batch is (end of batch - sent_at); the batch p50/p95 are combined weighted by rows, so the numbers are
close to (not exactly) the per-review p50/p95.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

import numpy as np
import pyarrow.dataset as ds

COMPOSE = ["docker", "compose", "-f", "infra/stream/docker-compose.yml"]
KAFKA = "steam-rec-kafka"
JOB = "steam-rec-stream-bench"
TOPIC = "steam.bench"
OUT = Path("data/bench")
CONTAINER_OUT = "/tmp/bench"


def sh(cmd: list[str], check: bool = True, **kw) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, check=check, text=True, capture_output=True, **kw)


def kafka_topics(*args: str) -> None:
    sh(["docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xmx64m", KAFKA, "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "kafka:9092", *args], check=False)


def reset_topic() -> None:
    kafka_topics("--delete", "--if-exists", "--topic", TOPIC)
    for _ in range(30):  # deletion is asynchronous
        time.sleep(1)
        kafka_topics("--create", "--if-not-exists", "--topic", TOPIC, "--partitions", "3", "--replication-factor", "1")
        out = sh(["docker", "exec", "-e", "KAFKA_HEAP_OPTS=-Xmx64m", KAFKA, "/opt/kafka/bin/kafka-topics.sh",
                  "--bootstrap-server", "kafka:9092", "--list"], check=False).stdout
        if TOPIC in out.split():
            return
    raise RuntimeError(f"could not recreate topic {TOPIC}")


def to_mib(s: str) -> float:
    num = float("".join(c for c in s if c.isdigit() or c == "."))
    unit = s.lstrip("0123456789.").strip().lower()
    return num * {"b": 1 / 2**20, "kib": 1 / 1024, "kb": 1 / 1024, "mib": 1, "mb": 1, "gib": 1024, "gb": 1024}[unit]


class Stats(threading.Thread):
    """Samples CPU % and memory of the job and Kafka containers every ~2 s."""

    def __init__(self) -> None:
        super().__init__(daemon=True)
        self.samples: dict[str, list[tuple[float, float]]] = {JOB: [], KAFKA: []}
        self.stop = threading.Event()

    def run(self) -> None:
        while not self.stop.is_set():
            out = sh(["docker", "stats", "--no-stream", "--format", "{{.Name}};{{.CPUPerc}};{{.MemUsage}}",
                      JOB, KAFKA], check=False).stdout
            for line in out.splitlines():
                name, cpu, mem = line.split(";")
                if name in self.samples and cpu.strip("%").replace(".", "").isdigit():
                    self.samples[name].append((float(cpu.strip("%")), to_mib(mem.split("/")[0].strip())))
            self.stop.wait(1)

    def summary(self, name: str) -> dict:
        s = np.array(self.samples[name] or [(0.0, 0.0)])
        return {"cpu_mean_pct": round(float(s[:, 0].mean()), 1), "cpu_max_pct": round(float(s[:, 0].max()), 1),
                "mem_max_mib": round(float(s[:, 1].max()))}


def weighted_quantile(values: np.ndarray, weights: np.ndarray, q: float) -> float:
    order = np.argsort(values)
    cum = np.cumsum(weights[order]) / weights.sum()
    return float(values[order][np.searchsorted(cum, q)])


def processed() -> int:
    """Rows processed so far, from the job's `batch N: X rows` log lines."""
    logs = sh(["docker", "logs", JOB], check=False).stdout
    rows = re.finditer(r"^batch \d+: ([\d,]+) rows", logs, re.MULTILINE)
    return sum(int(m.group(1).replace(",", "")) for m in rows)


def run_rate(rate: int, seconds: int, max_offsets: int) -> dict:
    n = rate * seconds
    out = OUT / f"r{rate}"
    shutil.rmtree(out, ignore_errors=True)
    reset_topic()
    sh(["docker", "rm", "-f", JOB], check=False)
    # Output inside the container (/tmp): a Docker Desktop bind mount (Windows/macOS) adds seconds per batch.
    sh([*COMPOSE, "run", "-d", "--name", JOB, "stream-job", "--topic", TOPIC, "--out", CONTAINER_OUT,
        "--max-offsets", str(max_offsets)])
    for _ in range(120):  # wait until the static top-k is cached and the query has started
        if "top-k:" in sh(["docker", "logs", JOB], check=False).stdout:
            break
        time.sleep(1)
    time.sleep(10)

    stats = Stats()
    stats.start()
    t0 = time.perf_counter()
    prod = sh([sys.executable, "-m", "streaming.producer", "--rate", str(rate), "--limit", str(n), "--topic", TOPIC])
    produce_s = time.perf_counter() - t0
    deadline = time.time() + 600
    while processed() < n and time.time() < deadline:
        time.sleep(1)
    drain_s = time.perf_counter() - t0
    stats.stop.set()
    stats.join()
    out.mkdir(parents=True)
    sh(["docker", "cp", f"{JOB}:{CONTAINER_OUT}/metrics", str(out / "metrics")])
    sh(["docker", "rm", "-f", JOB], check=False)

    m = ds.dataset(out / "metrics", format="parquet", partitioning="hive").to_table().to_pandas()
    rows = m["rows"].to_numpy().astype(float)
    busy = float((m["end"] - m["start"]).sum())
    res = {
        "rate": rate, "reviews": n, "processed": int(rows.sum()), "batches": len(m),
        "producer_rate": round(n / produce_s), "end_to_end_rate": round(n / drain_s),
        "spark_rate_busy": round(rows.sum() / busy),  # rows per second of batch processing time
        "batch_s_mean": round(busy / len(m), 2),
        "latency_p50_s": round(weighted_quantile(m["latency_p50_ms"].to_numpy(), rows, 0.5) / 1000, 2),
        "latency_p95_s": round(weighted_quantile(m["latency_p95_ms"].to_numpy(), rows, 0.95) / 1000, 2),
        "job": stats.summary(JOB), "kafka": stats.summary(KAFKA),
        "producer_log": prod.stdout.strip().splitlines()[-1],
    }
    print(json.dumps(res), flush=True)
    return res


def table(results: list[dict]) -> str:
    head = ("| Rate (review/s) | Review | Batch | Producer thực | End-to-end | Spark (lúc bận) | Batch TB (s) "
            "| p50 (s) | p95 (s) | CPU job TB / max | RAM job max | CPU Kafka TB | RAM Kafka max |")
    lines = [head, "|" + "---|" * 13]
    for r in results:
        lines.append(
            f"| {r['rate']:,} | {r['processed']:,} | {r['batches']} | {r['producer_rate']:,} | {r['end_to_end_rate']:,} "
            f"| {r['spark_rate_busy']:,} | {r['batch_s_mean']} | {r['latency_p50_s']} | {r['latency_p95_s']} "
            f"| {r['job']['cpu_mean_pct']}% / {r['job']['cpu_max_pct']}% | {r['job']['mem_max_mib']:,} MiB "
            f"| {r['kafka']['cpu_mean_pct']}% | {r['kafka']['mem_max_mib']:,} MiB |")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="Benchmark producer -> Kafka -> stream_job at several rates")
    ap.add_argument("--rates", default="100,1000,5000")
    ap.add_argument("--seconds", type=int, default=90, help="replay length per rate")
    ap.add_argument("--max-offsets", type=int, default=50_000)
    args = ap.parse_args(argv)

    OUT.mkdir(parents=True, exist_ok=True)
    results = [run_rate(int(r), args.seconds, args.max_offsets) for r in args.rates.split(",")]
    kafka_topics("--delete", "--if-exists", "--topic", TOPIC)
    (OUT / "results.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(table(results))


if __name__ == "__main__":
    main()
