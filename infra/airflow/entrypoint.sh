#!/usr/bin/env bash
# Write the admin password for Airflow's simple auth manager from the env (infra/.env), then run every Airflow
# component in this container (api-server, scheduler, dag-processor, triggerer).
set -euo pipefail
python3 - <<'PY'
import json, os
json.dump({"admin": os.environ["AIRFLOW_ADMIN_PASSWORD"]}, open("/opt/airflow/passwords.json", "w"))
PY
unset AIRFLOW_ADMIN_PASSWORD
airflow db migrate >/dev/null
exec airflow standalone
