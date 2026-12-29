"""The lab's surroundings: reset them, change them, and record changes as deploys."""

import difflib
import json
import os
import shutil
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
import requests

from pipelinelab import landing

SOURCE, WORK = Path("/lab/pipeline"), Path("/work/pipeline")
DEPLOYS = Path("/telemetry/deploys/pipeline.jsonl")
GATEWAY = os.environ.get("PUSHGATEWAY_URL", "http://pushgateway:9091")


def connect(user, application_name):
    return psycopg2.connect(
        host="postgres", dbname="shop", user=user, password=user, application_name=application_name
    )


def warehouse_sql(statement):
    with connect("shop_owner", "admin") as conn, conn.cursor() as cur:
        cur.execute(statement)


def reset():
    """Healthy code, healthy files, empty warehouse."""
    shutil.copytree(SOURCE, WORK, dirs_exist_ok=True, ignore=shutil.ignore_patterns("__pycache__"))
    landing.generate()
    warehouse_sql(Path("/lab/stack/schema.sql").read_text())
    requests.put(f"{GATEWAY}/api/v1/admin/wipe", timeout=10).raise_for_status()


def deploy(file, old, new, message):
    """Change pipeline code and log it the way a release tool would."""
    path = WORK / file
    before = path.read_text()
    if old not in before:
        raise ValueError(f"{old!r} not found in {file}")
    after = before.replace(old, new, 1)
    path.write_text(after)
    diff = "".join(difflib.unified_diff(before.splitlines(True), after.splitlines(True), file, file))
    record = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "event": "deploy",
        "file": file,
        "message": message,
        "diff": diff,
    }
    with DEPLOYS.open("a") as f:
        f.write(json.dumps(record) + "\n")


def harmless_deploy():
    """Every run ships one of these, so a deploy alone is never proof of a fault."""
    deploy("dbt/models/daily_revenue.sql", "count(*) as orders", "count(order_id) as orders", "Count by order id")


def hold_lock(table):
    """Take an exclusive lock and keep it until the returned connection closes."""
    conn = connect("export_user", "nightly_export")
    conn.cursor().execute(f"lock table {table} in access exclusive mode")
    return conn
