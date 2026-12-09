# Spark 4.0.5 (PySpark) + Java 17 + the Kafka connector, for streaming/stream_job.py.
# Linux container so the job runs the same on every host (no winutils on Windows).
FROM python:3.13-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir pyspark==4.0.5

# Resolve the Kafka connector at build time into /opt/ivy, so the job starts without Maven downloads.
ENV SPARK_KAFKA_PACKAGE=org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5 \
    SPARK_JARS_IVY=/opt/ivy
RUN python -c "from pyspark.sql import SparkSession as S; \
S.builder.master('local[1]').config('spark.jars.packages', '$SPARK_KAFKA_PACKAGE') \
.config('spark.jars.ivy', '$SPARK_JARS_IVY').getOrCreate().stop()"

WORKDIR /app
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
