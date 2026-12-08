# steam-rec/base: one image for spark-master, spark-workers and every Spark driver (Airflow tasks, one-off runs).
# Driver and executors must share Python 3.13 + the same libs + the steam_rec package (mapInPandas ships pickled
# closures), so they all run this image. Build context = repo root (see .dockerignore).
FROM ghcr.io/astral-sh/uv:0.13.10 AS uv
FROM eclipse-temurin:17-jre AS jre

FROM python:3.13-slim
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/steam-rec/.venv/bin:/opt/java/openjdk/bin:$PATH \
    UV_LINK_MODE=copy UV_COMPILE_BYTECODE=1 UV_PYTHON_DOWNLOADS=never \
    PYSPARK_PYTHON=/opt/steam-rec/.venv/bin/python PYSPARK_DRIVER_PYTHON=/opt/steam-rec/.venv/bin/python \
    SPARK_NO_DAEMONIZE=1 PYTHONUNBUFFERED=1
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
COPY --from=uv /uv /usr/local/bin/uv
RUN apt-get update && apt-get install -y --no-install-recommends procps tini curl && rm -rf /var/lib/apt/lists/*
WORKDIR /opt/steam-rec

# 1) third-party deps (cached layer). pyspark is an sdist on PyPI (~430 MB): prefer the wheel prefetched from the
#    host uv cache in infra/spark/wheels/ (empty dir = download from PyPI).
COPY pyproject.toml uv.lock README.md ./
COPY infra/spark/wheels/ /tmp/wheels/
ARG UV_GROUPS=""
RUN uv venv -p /usr/local/bin/python3.13 .venv \
 && uv export --frozen --no-dev --no-hashes --no-emit-project $UV_GROUPS -o /tmp/req.txt \
 && uv pip install --find-links /tmp/wheels -r /tmp/req.txt \
 && rm -rf /tmp/wheels /root/.cache

# 2) S3A connector inside Spark's own classpath: no spark.jars.packages / ivy download at runtime, and executors
#    get the same jars (STEAM_REC_S3A_JARS_IN_IMAGE=1 makes get_spark skip spark.jars.packages).
COPY infra/spark/jars/*.jar /tmp/jars/
RUN cp /tmp/jars/*.jar "$(python -c 'import pyspark,os;print(os.path.dirname(pyspark.__file__))')/jars/" \
 && rm -rf /tmp/jars
ENV STEAM_REC_S3A_JARS_IN_IMAGE=1

# 3) the project itself (editable: REPO_ROOT=/opt/steam-rec, configs/ next to src/)
COPY src/ src/
COPY configs/ configs/
RUN uv pip install --no-deps -e . && mkdir -p data /tmp/spark-local
ARG GIT_SHA=unknown
ENV STEAM_REC_GIT_SHA=$GIT_SHA \
    SPARK_HOME=/opt/steam-rec/.venv/lib/python3.13/site-packages/pyspark
ENTRYPOINT ["/usr/bin/tini", "--"]
CMD ["steam-rec", "--help"]
