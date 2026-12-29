# Fault-injection lab

A small shop pipeline that breaks in known ways. It produces realistic logs, metrics and lineage in Grafana, together with the true cause of each problem, so an assistant's diagnosis can be scored.

Everything runs locally in Docker. It needs about 4 GB of memory for the running stack.

## Quick start

```bash
docker compose build
docker compose up -d --wait
docker compose exec lab python -m pipelinelab list
docker compose exec lab python -m pipelinelab replay table_locked
```

The first start takes about a minute, and `--wait` returns once Airflow has loaded the pipeline.

- Grafana: <http://localhost:3000>. Use **Explore** with the Loki or Prometheus source.
- Airflow: <http://localhost:8080>

If those ports are taken, set `GRAFANA_PORT` and `AIRFLOW_PORT`.

Replay everything with `replay all`, or repeat with `replay all --times 3`. Each run takes 15 to 45 seconds. Delete the lab and its data with `docker compose down -v`.

## The pipeline

CSV files → Airflow loads raw tables in Postgres → Spark joins them → dbt builds the reporting tables. Two extra steps record facts about each table, such as row counts and missing values.

## Where the evidence is

| Loki label | Contents |
| --- | --- |
| `job="airflow"` | Task logs |
| `job="pipeline"` | Table profiles, Spark stage metrics and query plans |
| `job="lineage"` | OpenLineage events from Airflow, Spark and dbt |
| `job="deploys"` | Code and settings changes, with diffs |
| `job="postgres"` | Database logs, including errors and lock waits |

Prometheus holds the row counts and missing-value shares from the latest run.

## Faults

| Fault | Kind | What goes wrong |
| --- | --- | --- |
| `source_column_renamed` | Breakage | The customers file renames `customer_id` |
| `price_format_changed` | Breakage | Prices arrive with a decimal comma |
| `read_permission_revoked` | Breakage | Spark loses access to a table |
| `table_locked` | Breakage | Another session holds a lock on a table |
| `country_missing` | Silent | 40% of customer countries are blank |
| `orders_file_stale` | Silent | The latest three days of orders are missing |
| `orders_delivered_twice` | Silent | Every order arrives twice |
| `prices_in_cents` | Silent | Prices switch from dollars to cents |
| `model_drops_guests` | Silent | A dbt change filters out guest orders |
| `customer_skew` | Performance | One customer owns 65% of orders |
| `broadcast_join_disabled` | Performance | A settings change forces a slower join |
| `full_history_scan` | Performance | Spark reads a year of orders instead of 60 days |

Every run also ships one harmless code change, so a deploy alone is never proof of a cause.

## What a replay checks

1. The run ends as expected: failed at the right task for breakages, successful for the rest.
2. Each piece of evidence can be found through Grafana.
3. Lineage connects the cause to the affected table, or records the failed task.
4. The fault's name does not appear in the telemetry.

A `healthy` run checks the opposite: none of the fault evidence is present.

Results and the true cause are saved in `runs/`. **Never give the assistant access to `runs/` or `pipelinelab/`, because they contain the answers.**

## Adding a fault

Add an entry to `pipelinelab/faults.py` with an inject function, the true cause and the queries that find its evidence. Then replay both the fault and `healthy`.

## Using another warehouse

Warehouse code is in `pipeline/warehouse.py`, the dbt profile, `stack/schema.sql` and `pipelinelab/world.py`. The `table_locked` and `read_permission_revoked` faults depend on Postgres behavior and would need equivalents.

## Limits

- Data volumes are tiny, so performance faults show in Spark's plans and record counts, not in long runtimes.
- There are no traces yet, so Tempo is not included.
- Passwords are fixed and Grafana needs no login. Ports are only open to your own machine; do not deploy this anywhere shared.
