#!/usr/bin/env bash
# prefetch.sh — put the heavy build inputs next to the Dockerfile so `docker compose build` does not re-download them:
#   infra/spark/jars/   hadoop-aws 3.4.1 + AWS SDK v2 bundle (~560 MB) + wildfly-openssl   (gitignored)
#   infra/spark/wheels/ pyspark 4.0.5 wheel built by uv (~430 MB sdist on PyPI)               (gitignored)
# Uses the host caches first (~/.ivy2.5.2, ~/.cache/uv); otherwise downloads the jars from Maven Central
# (on a fresh VPS). Idempotent.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
JARS="$ROOT/infra/spark/jars" WHEELS="$ROOT/infra/spark/wheels"
mkdir -p "$JARS" "$WHEELS"
M2=https://repo1.maven.org/maven2
declare -A WANT=(
  [org.apache.hadoop_hadoop-aws-3.4.1.jar]="$M2/org/apache/hadoop/hadoop-aws/3.4.1/hadoop-aws-3.4.1.jar"
  [software.amazon.awssdk_bundle-2.24.6.jar]="$M2/software/amazon/awssdk/bundle/2.24.6/bundle-2.24.6.jar"
  [org.wildfly.openssl_wildfly-openssl-1.1.3.Final.jar]="$M2/org/wildfly/openssl/wildfly-openssl/1.1.3.Final/wildfly-openssl-1.1.3.Final.jar"
)
for j in "${!WANT[@]}"; do
  [[ -s "$JARS/$j" ]] && continue
  if [[ -s "$HOME/.ivy2.5.2/jars/$j" ]]; then cp "$HOME/.ivy2.5.2/jars/$j" "$JARS/$j"; echo "jar  $j (host ivy cache)"
  else echo "jar  $j (downloading)"; curl -fsSL -o "$JARS/$j.part" "${WANT[$j]}" && mv "$JARS/$j.part" "$JARS/$j"; fi
done
if ! ls "$WHEELS"/pyspark-4.0.5-*.whl >/dev/null 2>&1; then
  whl=$(find "${UV_CACHE_DIR:-$HOME/.cache/uv}" -name 'pyspark-4.0.5-py2.py3-none-any.whl' -type f 2>/dev/null | head -1 || true)
  if [[ -n "$whl" ]]; then cp "$whl" "$WHEELS/"; echo "whl  pyspark 4.0.5 (host uv cache)"
  else echo "whl  pyspark not cached: the image build will download it from PyPI (~430 MB)"; fi
fi
touch "$WHEELS/.keep"
du -sh "$JARS" "$WHEELS"
