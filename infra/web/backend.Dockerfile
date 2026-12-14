# steam-rec/web-backend: FastAPI demo (web/backend) on top of steam-rec-base + the locked `web` dependency group.
# Reads the serving bundle v4.1 from data/serving (mounted read-only; web group includes confluent-kafka for re-ranking);
# does not need Spark.
FROM steam-rec-base
RUN uv export --frozen --only-group web --no-hashes --no-emit-project -o /tmp/web.txt \
 && uv pip install -r /tmp/web.txt && rm -rf /tmp/web.txt /root/.cache
COPY web/backend/ web/backend/
EXPOSE 8000
CMD ["uvicorn", "main:app", "--app-dir", "web/backend", "--host", "0.0.0.0", "--port", "8000"]
