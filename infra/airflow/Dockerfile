# steam-rec/airflow: Airflow 3 (LocalExecutor, Postgres) on top of steam-rec-base, so every task can be a Spark driver
# (`steam-rec run ... --env cluster`) without a docker socket. Airflow lives in its own venv (/opt/airflow-venv)
# with the official constraints; the pipeline keeps its own locked venv (/opt/steam-rec/.venv): no version clash.
FROM steam-rec-base
ARG AIRFLOW_VERSION=3.4.0
RUN uv venv -p /usr/local/bin/python3.13 /opt/airflow-venv \
 && VIRTUAL_ENV=/opt/airflow-venv uv pip install "apache-airflow[postgres]==${AIRFLOW_VERSION}" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.13.txt" \
 && ln -s /opt/airflow-venv/bin/airflow /usr/local/bin/airflow \
 && rm -rf /root/.cache
ENV AIRFLOW_HOME=/opt/airflow
COPY infra/airflow/entrypoint.sh /usr/local/bin/airflow-entrypoint
RUN chmod +x /usr/local/bin/airflow-entrypoint && mkdir -p /opt/airflow/dags /opt/airflow/logs
EXPOSE 8080 4040
ENTRYPOINT ["/usr/bin/tini", "--", "airflow-entrypoint"]
