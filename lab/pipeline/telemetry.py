"""Structured events the pipeline emits about itself."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.environ.get("TELEMETRY_DIR", "/telemetry"))


def emit(event, **fields):
    record = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "event": event,
        "dag_id": os.environ.get("DAG_ID", ""),
        "run_id": os.environ.get("RUN_ID", ""),
        "task_id": os.environ.get("TASK_ID", ""),
        **fields,
    }
    path = ROOT / "events" / f"{record['task_id'] or 'pipeline'}.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as f:
        f.write(json.dumps(record) + "\n")
