"""Spark Structured Streaming over topic `steam.reviews` (docs/streaming-kafka.md, sections 4 and 5.3).

    docker compose -f infra/stream/docker-compose.yml run --rm stream-job          # keep running
    docker compose -f infra/stream/docker-compose.yml run --rm stream-job --once   # drain the topic, then stop

Every micro-batch writes three partial tables to data/stream/<name>/batch_id=NNNNNN/:

- hot:      date, app_id, reviews, positives            (sum over batches -> hot games per day / window)
- hitrate:  week, model, events, hits                   (sum over batches -> hit-rate per model and week)
- metrics:  one row per batch: rows, batch start/end, latency p50/p95/max in ms (end of batch - sent_at)

Exactly-once: the checkpoint tracks Kafka offsets, and a batch replayed after a crash overwrites its own
batch_id directory instead of adding to it, so summing the partials never double counts.
"""

from __future__ import annotations

import argparse
import os
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# serving bundle v4.1 (scripts/demo/fetch_serving.py): one file per system in topk/, each with a `model` column, so
# Spark reads the whole directory; older layout (fetch_stream.py): one long file
SERVING_TOPK = "data/serving/v4.1/topk"
TOPK = SERVING_TOPK if os.path.isdir(SERVING_TOPK) else "data/replay/topk_stream.parquet"
OUT = "data/stream"
TOPIC = "steam.reviews"

EVENT_SCHEMA = T.StructType([
    T.StructField("user_id", T.LongType()),
    T.StructField("app_id", T.IntegerType()),
    T.StructField("is_recommended", T.BooleanType()),
    T.StructField("hours", T.FloatType()),
    T.StructField("date", T.DateType()),
    T.StructField("sent_at", T.TimestampType()),
])


def build_spark(master: str, driver_memory: str) -> SparkSession:
    b = (SparkSession.builder.master(master).appName("steam-rec-stream")
         .config("spark.driver.memory", driver_memory)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "4"))
    if pkg := os.environ.get("SPARK_KAFKA_PACKAGE"):
        b = b.config("spark.jars.packages", pkg)
    if ivy := os.environ.get("SPARK_JARS_IVY"):
        b = b.config("spark.jars.ivy", ivy)
    return b.getOrCreate()


def load_user_recs(spark: SparkSession, path: str, models: list[str] | None = None) -> DataFrame:
    """One row per (user_id, model) with that model's top-20 as an array (100k rows per model instead of 2M).
    models: keep only these systems (default: every system in the files)."""
    topk = spark.read.parquet(path).select("user_id", "model", "app_id")
    if models:
        topk = topk.filter(F.col("model").isin(models))
    return topk.groupBy("user_id", "model").agg(F.collect_list("app_id").alias("recs"))


def parse(kafka_df: DataFrame) -> DataFrame:
    v = F.from_json(F.col("value").cast("string"), EVENT_SCHEMA, {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSX"})
    return kafka_df.select(v.alias("e")).select("e.*")


def hot_partial(events: DataFrame) -> DataFrame:
    return events.groupBy("date", "app_id").agg(
        F.count("*").alias("reviews"),
        F.sum(F.col("is_recommended").cast("int")).alias("positives"),
    )


def hitrate_partial(events: DataFrame, user_recs: DataFrame) -> DataFrame:
    """Section 4: counted event = positive review of a user who has a top-20 for that model; hit = game in it."""
    covered = events.filter("is_recommended").join(user_recs, "user_id")  # one row per (review, model)
    return covered.groupBy(F.date_trunc("week", "date").cast("date").alias("week"), "model").agg(
        F.count("*").alias("events"),
        F.sum(F.array_contains("recs", F.col("app_id")).cast("int")).alias("hits"),
    )


def _write(df: DataFrame, out: str, name: str, batch_id: int) -> None:
    df.coalesce(1).write.mode("overwrite").parquet(f"{out}/{name}/batch_id={batch_id:06d}")


def make_handler(spark: SparkSession, user_recs: DataFrame, out: str):
    def handle(batch: DataFrame, batch_id: int) -> None:
        start = time.time()
        ev = batch.persist()
        rows = ev.count()
        if rows:
            _write(hot_partial(ev), out, "hot", batch_id)
            _write(hitrate_partial(ev, user_recs), out, "hitrate", batch_id)
            ms = F.unix_millis("sent_at")
            s = ev.agg(F.percentile_approx(ms, [0.05, 0.5], 10_000).alias("q"), F.min(ms).alias("first"),
                       F.min("date").alias("d0"), F.max("date").alias("d1")).first()
            end = time.time()
            end_ms = int(end * 1000)
            # latency of a review = end of its batch - sent_at, so p95 latency comes from the 5% oldest sent_at
            metrics = spark.createDataFrame([(
                rows, start, end, end_ms - s.q[1], end_ms - s.q[0], end_ms - s["first"], s.d0, s.d1,
            )], "rows long, start double, end double, latency_p50_ms long, latency_p95_ms long, "
                "latency_max_ms long, date_min date, date_max date")
            _write(metrics, out, "metrics", batch_id)
            print(f"batch {batch_id}: {rows:,} rows, {s.d0}..{s.d1}, {rows / max(end - start, 1e-9):,.0f} rows/s, "
                  f"p50 {end_ms - s.q[1]} ms, p95 {end_ms - s.q[0]} ms", flush=True)
        ev.unpersist()

    return handle


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(description="Spark Structured Streaming: hot games, hit-rate, latency")
    ap.add_argument("--once", action="store_true", help="process everything in the topic, then stop")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--topk", default=TOPK, help="top-K directory (serving bundle) or file")
    ap.add_argument("--models", default=os.environ.get("STREAM_MODELS", ""),
                    help="comma-separated systems to track (default: all in --topk)")
    ap.add_argument("--out", default=OUT)
    ap.add_argument("--max-offsets", type=int, default=50_000, help="max Kafka records per micro-batch")
    ap.add_argument("--master", default=os.environ.get("SPARK_MASTER", "local[2]"))
    ap.add_argument("--driver-memory", default=os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
    args = ap.parse_args(argv)

    spark = build_spark(args.master, args.driver_memory)
    spark.sparkContext.setLogLevel("WARN")
    models = [m for m in args.models.split(",") if m.strip()] or None
    user_recs = load_user_recs(spark, args.topk, models).cache()
    print(f"top-k: {user_recs.count():,} (user, model) rows", flush=True)

    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", args.bootstrap)
             .option("subscribe", args.topic)
             .option("startingOffsets", "earliest")
             .option("maxOffsetsPerTrigger", args.max_offsets)
             .load())
    writer = (parse(kafka).writeStream.queryName("steam_reviews")
              .foreachBatch(make_handler(spark, user_recs, args.out))
              .option("checkpointLocation", f"{args.out}/_checkpoint/steam_reviews"))
    if args.once:
        writer = writer.trigger(availableNow=True)
    query = writer.start()
    query.awaitTermination()
    spark.stop()


if __name__ == "__main__":
    main()
