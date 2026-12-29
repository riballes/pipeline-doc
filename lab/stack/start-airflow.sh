#!/usr/bin/env bash
set -euo pipefail
/opt/tools/bin/python -m pipelinelab reset
/usr/local/bin/airflow db migrate
exec /usr/local/bin/airflow standalone
