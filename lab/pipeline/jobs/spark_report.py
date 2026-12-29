"""Turn a Spark event log into a few events: one per stage, one per query plan."""

import json
import re
from collections import defaultdict
from statistics import median


def _final_plan(info):
    parts = [info["nodeName"]]
    for child in info.get("children", []):
        parts += _final_plan(child)
    return parts


def report(path):
    # Spark 4 writes a directory of rolled logs; older layouts write one file.
    if not path.exists():
        path = path.with_name(f"eventlog_v2_{path.name}")
    files = sorted(path.glob("events_*")) if path.is_dir() else [path]
    tasks, plans, events = defaultdict(list), {}, []
    app = path.name.removeprefix("eventlog_v2_")
    for file in files:
        for line in file.open():
            e = json.loads(line)
            kind = e["Event"].rsplit(".", 1)[-1]
            if kind == "SparkListenerTaskEnd" and e.get("Task Metrics"):
                m, read = e["Task Metrics"], e["Task Metrics"]["Shuffle Read Metrics"]
                tasks[e["Stage ID"]].append(
                    {
                        "run_ms": m["Executor Run Time"],
                        "input": m["Input Metrics"]["Records Read"],
                        "shuffle": read["Total Records Read"],
                        "spill": m["Disk Bytes Spilled"],
                    }
                )
            elif kind in ("SparkListenerSQLExecutionStart", "SparkListenerSQLAdaptiveExecutionUpdate"):
                plans[e["executionId"]] = (_final_plan(e["sparkPlanInfo"]), e["physicalPlanDescription"])
    for stage, rows in sorted(tasks.items()):
        shuffle = [t["shuffle"] for t in rows]
        events.append(
            {
                "event": "spark_stage",
                "app_id": app,
                "stage_id": stage,
                "tasks": len(rows),
                "input_records": sum(t["input"] for t in rows),
                "shuffle_records": sum(shuffle),
                "largest_task_share": round(max(shuffle) / sum(shuffle), 3) if sum(shuffle) else 0,
                "median_task_records": median(shuffle),
                "spilled_bytes": sum(t["spill"] for t in rows),
                "run_ms": sum(t["run_ms"] for t in rows),
            }
        )
    for execution, (nodes, text) in sorted(plans.items()):
        joins = [n for n in nodes if "Join" in n]
        if joins:
            pushed = re.findall(r"PushedFilters: \[(.*?)\]", text)
            events.append(
                {
                    "event": "spark_plan",
                    "app_id": app,
                    "execution_id": execution,
                    "joins": ",".join(joins),
                    "pushed_filters": " | ".join(p for p in pushed if p),
                    "plan": text[:20000],
                }
            )
    return events
