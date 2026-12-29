from datetime import timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG
from openlineage.client.event_v2 import Dataset

NAMESPACE = "postgres://postgres:5432"
PYTHON = "/opt/tools/bin/python"
PLUGIN = "macros.OpenLineageProviderPlugin"
IDENTITY = {"DAG_ID": "{{ dag.dag_id }}", "RUN_ID": "{{ run_id }}", "TASK_ID": "{{ task.task_id }}"}
RAW = ["customers", "products", "orders", "order_items"]


def table(name):
    return Dataset(namespace=NAMESPACE, name=f"shop.{name}")


def step(task_id, command, reads=(), writes=(), **env):
    return BashOperator(
        task_id=task_id,
        bash_command=command,
        env=IDENTITY | env,
        append_env=True,
        cwd="/work",
        inlets=list(reads),
        outlets=list(writes),
    )


SPARK_CONF = {
    "spark.master": "local[2]",
    "spark.driver.memory": "1g",
    "spark.driver.extraJavaOptions": "--add-opens=java.base/java.security=ALL-UNNAMED",
    "spark.ui.enabled": "false",
    "spark.jars": "/opt/jars/openlineage-spark.jar,/opt/jars/postgresql.jar",
    # The lab's tables are tiny, so Spark would normally hide the problems it studies.
    "spark.sql.autoBroadcastJoinThreshold": "-1",
    "spark.sql.adaptive.coalescePartitions.enabled": "false",
    "spark.eventLog.enabled": "true",
    "spark.eventLog.compress": "false",
    "spark.eventLog.dir": "/telemetry/spark-events",
    "spark.extraListeners": "io.openlineage.spark.agent.OpenLineageSparkListener",
    "spark.openlineage.namespace": "lab",
    "spark.openlineage.transport.type": "file",
    "spark.openlineage.transport.location": "/telemetry/lineage/spark.jsonl",
    "spark.openlineage.parentJobNamespace": f"{{{{ {PLUGIN}.lineage_job_namespace() }}}}",
    "spark.openlineage.parentJobName": f"{{{{ {PLUGIN}.lineage_job_name(task_instance) }}}}",
    "spark.openlineage.parentRunId": f"{{{{ {PLUGIN}.lineage_run_id(task_instance) }}}}",
}
DBT = "cd /work/pipeline/dbt && {cmd} --profiles-dir ."
DBT_ENV = {
    "OPENLINEAGE_NAMESPACE": "lab",
    "OPENLINEAGE_PARENT_ID": f"{{{{ {PLUGIN}.lineage_parent_id(task_instance) }}}}",
    "OPENLINEAGE__TRANSPORT__TYPE": "file",
    "OPENLINEAGE__TRANSPORT__LOG_FILE_PATH": "/telemetry/lineage/dbt.jsonl",
    "OPENLINEAGE__TRANSPORT__APPEND": "true",
}

with DAG(
    "orders_pipeline",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=5)},
) as dag:
    ingest = [
        step(f"ingest_{name}", f"{PYTHON} -m pipeline.jobs.ingest {name}", writes=[table(f"raw.{name}")])
        for name in RAW
    ]
    profile_raw = step(
        "profile_raw", f"{PYTHON} -m pipeline.jobs.profile_tables " + " ".join(f"raw.{n}" for n in RAW)
    )
    enrich = step(
        "enrich_orders",
        "/opt/tools/bin/spark-submit "
        + " ".join(f"--conf '{k}={v}'" for k, v in SPARK_CONF.items())
        + " /work/pipeline/jobs/enrich_orders.py",
    )
    transform = step("dbt_run", DBT.format(cmd="dbt-ol run"), **DBT_ENV)
    test = step("dbt_test", DBT.format(cmd="dbt test"))
    profile_marts = step(
        "profile_marts",
        f"{PYTHON} -m pipeline.jobs.profile_tables staging.order_lines marts.fct_orders marts.daily_revenue",
    )
    ingest >> profile_raw >> enrich >> transform >> test >> profile_marts
