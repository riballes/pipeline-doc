"""Replays a fault and checks that its evidence can be found through Grafana."""

import json
import time
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path

import requests

from pipelinelab import world
from pipelinelab.faults import BY_NAME, FAULTS, Evidence

AIRFLOW, GRAFANA, DAG = "http://localhost:8080", "http://grafana:3000", "orders_pipeline"
RUNS = Path("/runs")


class Airflow:
    def __init__(self):
        self.http = requests.Session()
        token = self.http.get(f"{AIRFLOW}/auth/token", timeout=10)
        token.raise_for_status()
        self.http.headers["Authorization"] = f"Bearer {token.json()['access_token']}"

    def call(self, method, path, **kwargs):
        response = self.http.request(method, f"{AIRFLOW}/api/v2/dags/{DAG}{path}", timeout=30, **kwargs)
        response.raise_for_status()
        return response.json()

    def run(self, timeout=300):
        run_id = f"manual__{datetime.now(timezone.utc):%Y%m%dT%H%M%S}"
        self.call("POST", "/dagRuns", json={"dag_run_id": run_id, "logical_date": None})
        deadline = time.time() + timeout
        while time.time() < deadline:
            state = self.call("GET", f"/dagRuns/{run_id}")["state"]
            if state in ("success", "failed"):
                tasks = self.call("GET", f"/dagRuns/{run_id}/taskInstances")["task_instances"]
                return run_id, state, {t["task_id"]: t["state"] for t in tasks}
            time.sleep(1)
        raise TimeoutError(f"{run_id} did not finish in {timeout}s")


def search(evidence, start, end):
    """Number of results for one evidence query inside the incident's time window."""
    if evidence.source == "loki":
        path, params = "loki/loki/api/v1/query_range", {"start": int(start * 1e9), "end": int(end * 1e9), "limit": 50}
    else:
        path, params = "prometheus/api/v1/query", {"time": end}
    response = requests.get(
        f"{GRAFANA}/api/datasources/proxy/uid/{path}", params={"query": evidence.query, **params}, timeout=30
    )
    if not response.ok:
        raise RuntimeError(f"{evidence.query}: {response.text}")
    return sum(len(r.get("values", [1])) for r in response.json()["data"]["result"])


def lineage(start, end):
    """Table-to-table edges and failed jobs, from the run's OpenLineage events."""
    response = requests.get(
        f"{GRAFANA}/api/datasources/proxy/uid/loki/loki/api/v1/query_range",
        params={"query": '{job="lineage"}', "start": int(start * 1e9), "end": int(end * 1e9), "limit": 1000},
        timeout=30,
    )
    response.raise_for_status()
    edges, failed = set(), set()
    for stream in response.json()["data"]["result"]:
        for _, line in stream["values"]:
            event = json.loads(line)
            if event.get("eventType") == "FAIL":
                failed.add(event["job"]["name"])
            for a in event.get("inputs", []):
                for b in event.get("outputs", []):
                    edges.add((a["name"].removeprefix("shop."), b["name"].removeprefix("shop.")))
    return edges, failed


def reaches(edges, start, goal):
    seen, frontier = {start}, [start]
    while frontier:
        here = frontier.pop()
        for a, b in edges:
            if a == here and b not in seen:
                seen.add(b)
                frontier.append(b)
    return goal in seen


def wait_for_shipping(run_id, start):
    """Loki has everything once the run's last lineage event arrives; Prometheus needs one more scrape."""
    query = f'{{job="airflow"}} | run_id="{run_id}"'
    previous, deadline = -1, time.time() + 40
    while time.time() < deadline:
        response = requests.get(
            f"{GRAFANA}/api/datasources/proxy/uid/loki/loki/api/v1/query",
            params={"query": f'sum(count_over_time({query}[1h]))'},
            timeout=30,
        ).json()["data"]["result"]
        count = int(response[0]["value"][1]) if response else 0
        if count and count == previous:
            break
        previous = count
        time.sleep(3)
    time.sleep(5)


def replay(name):
    """Run one incident. `name` is a fault, or "healthy" for a run with nothing wrong."""
    fault = BY_NAME.get(name)
    if not fault and name != "healthy":
        raise SystemExit(f"Unknown fault: {name}. Choose from: healthy, {', '.join(BY_NAME)}")
    world.reset()
    airflow, start = Airflow(), time.time()
    world.harmless_deploy()
    held = fault.inject() if fault else None
    try:
        run_id, state, tasks = airflow.run()
    finally:
        if hasattr(held, "close"):
            held.close()
    wait_for_shipping(run_id, start)
    end = time.time()

    expected = "failed" if fault and fault.failed_task else "success"
    problems = [] if state == expected else [f"run ended {state}, expected {expected}: {tasks}"]
    if fault and fault.failed_task and tasks.get(fault.failed_task) != "failed":
        problems.append(f"{fault.failed_task} should have failed: {tasks}")
    edges, failed_jobs = lineage(start, end)
    if fault and fault.failed_task:
        if f"{DAG}.{fault.failed_task}" not in failed_jobs:
            problems.append(f"no lineage failure event for {fault.failed_task}: {sorted(failed_jobs)}")
    else:
        root = fault.root_object if fault and "." in fault.root_object and not fault.root_object.endswith(".yml") else "raw.orders"
        goal = fault.affects if fault else "marts.daily_revenue"
        if not reaches(edges, root, goal):
            problems.append(f"no lineage path from {root} to {goal}: {sorted(edges)}")
    checks = []
    for other in [fault] if fault else FAULTS:
        for evidence in other.evidence:
            found = search(evidence, start, end)
            checks.append({"fault": other.name, **asdict(evidence), "found": found})
            if bool(found) != bool(fault):
                problems.append(f"{'missing' if fault else 'unexpected'} evidence for {other.name}: {evidence.query}")

    leak = Evidence("leak", "loki", f'{{job=~".+"}} |= "{name}"')
    if fault and search(leak, start, end):
        problems.append("the fault's name appears in the telemetry")

    folder = RUNS / f"{run_id.removeprefix('manual__')}-{name}"
    folder.mkdir(parents=True)
    truth = {k: getattr(fault, k) for k in ("name", "kind", "root_cause", "root_object", "affects")} if fault else {"name": "healthy"}
    result = {
        "run_id": run_id, "window": [start, end], "state": state, "tasks": tasks,
        "truth": truth, "evidence": checks, "lineage": sorted(edges), "problems": problems,
    }
    (folder / "incident.json").write_text(json.dumps(result, indent=2))
    print(f"{'PASS' if not problems else 'FAIL'}  {name:26} {end - start:4.0f}s  {run_id}", flush=True)
    for problem in problems:
        print(f"      {problem}", flush=True)
    return not problems
