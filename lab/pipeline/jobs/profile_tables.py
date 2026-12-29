"""Record basic facts about each table, as events and as Prometheus metrics."""

import os
import sys
import time

import requests

from pipeline import telemetry, warehouse

GATEWAY = os.environ.get("PUSHGATEWAY_URL", "http://pushgateway:9091")

for full_name in sys.argv[1:]:
    schema, table = full_name.split(".")
    facts = warehouse.profile(schema, table)
    today = time.time() // 86400
    for name in [n for n in facts if n.startswith("latest_day_")]:
        facts[f"days_old_{name.removeprefix('latest_day_')}"] = today - facts.pop(name)
    print(f"{full_name}: {facts}")
    telemetry.emit("table_profile", table=full_name, **facts)

    lines = ["# TYPE pipeline_table_rows gauge", f"pipeline_table_rows {facts['rows']}"]
    lines += ["# TYPE pipeline_column_null_fraction gauge"]
    lines += [
        f'pipeline_column_null_fraction{{column="{n.removeprefix("nulls_")}"}} {v}'
        for n, v in facts.items()
        if n.startswith("nulls_")
    ]
    requests.post(
        f"{GATEWAY}/metrics/job/pipeline/table/{full_name}", data="\n".join(lines) + "\n", timeout=10
    ).raise_for_status()
