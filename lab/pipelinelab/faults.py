"""The fault catalog. Each fault has one known cause and queries that find its evidence.

Every query must return data during the fault and nothing during a healthy run.
Nothing here may reach the telemetry: the assistant under test must not see the answer.
"""

import random
from collections.abc import Callable
from dataclasses import dataclass, field

from pipelinelab import landing
from pipelinelab.world import deploy, hold_lock, warehouse_sql


@dataclass(frozen=True)
class Evidence:
    shows: str  # "symptom" or "cause"
    source: str  # "loki" or "prometheus"
    query: str


@dataclass(frozen=True)
class Fault:
    name: str
    kind: str  # "breakage", "silent" or "performance"
    root_cause: str
    root_object: str
    affects: str
    inject: Callable[[], object]
    evidence: list[Evidence] = field(default_factory=list)
    failed_task: str | None = None


def loki(shows, query):
    return Evidence(shows, "loki", query)


def prom(shows, query):
    return Evidence(shows, "prometheus", query)


def profile(shows, table, condition):
    return loki(shows, f'{{job="pipeline"}} | json | event="table_profile" | table="{table}" | {condition}')


def rename_customer_id():
    landing.write(
        "customers",
        [{"cust_id": c["customer_id"], "country": c["country"], "segment": c["segment"]} for c in landing.read("customers")],
    )


def comma_decimals():
    items = landing.read("order_items")
    for item in items[-2000:]:
        item["unit_price"] = item["unit_price"].replace(".", ",")
    landing.write("order_items", items)


def blank_countries():
    rng, customers = random.Random(1), landing.read("customers")
    for c in customers:
        if rng.random() < 0.4:
            c["country"] = ""
    landing.write("customers", customers)


def stale_orders():
    orders = landing.read("orders")
    days = sorted({o["order_date"] for o in orders})
    landing.write("orders", [o for o in orders if o["order_date"] < days[-3]])


def repeat_orders():
    orders = landing.read("orders")
    landing.write("orders", orders + orders)


def prices_in_cents():
    items = landing.read("order_items")
    for item in items:
        item["unit_price"] = f"{float(item['unit_price']) * 100:.2f}"
    landing.write("order_items", items)


def one_huge_customer():
    rng, orders = random.Random(2), landing.read("orders")
    for o in orders:
        if rng.random() < 0.65:
            o["customer_id"] = "C00042"
    landing.write("orders", orders)


FAULTS = [
    Fault(
        name="source_column_renamed",
        kind="breakage",
        root_cause="The customers file renamed customer_id to cust_id.",
        root_object="raw.customers",
        affects="staging.order_lines",
        inject=rename_customer_id,
        failed_task="enrich_orders",
        evidence=[
            loki("symptom", '{job="airflow", task_id="enrich_orders"} |= "UNRESOLVED_COLUMN" |= "customer_id"'),
            profile("cause", "raw.customers", 'nulls_cust_id != ""'),
        ],
    ),
    Fault(
        name="price_format_changed",
        kind="breakage",
        root_cause="The order_items file started writing prices with a decimal comma.",
        root_object="raw.order_items",
        affects="staging.order_lines",
        inject=comma_decimals,
        failed_task="profile_raw",
        evidence=[
            loki("symptom", '{job="airflow", task_id="profile_raw"} |= "invalid input syntax for type numeric"'),
            loki("cause", '{job="postgres"} |= "invalid input syntax for type numeric" |~ "\\\\d+,\\\\d+"'),
        ],
    ),
    Fault(
        name="read_permission_revoked",
        kind="breakage",
        root_cause="spark_user lost read access to raw.customers.",
        root_object="raw.customers",
        affects="staging.order_lines",
        inject=lambda: warehouse_sql("revoke select on raw.customers from spark_user"),
        failed_task="enrich_orders",
        evidence=[
            loki("symptom", '{job="airflow", task_id="enrich_orders"} |= "permission denied for table customers"'),
            loki("cause", '{job="postgres"} | json | user="spark_user" | message="permission denied for table customers"'),
        ],
    ),
    Fault(
        name="table_locked",
        kind="breakage",
        root_cause="A session named nightly_export held an exclusive lock on raw.products.",
        root_object="raw.products",
        affects="raw.products",
        inject=lambda: hold_lock("raw.products"),
        failed_task="ingest_products",
        evidence=[
            loki("symptom", '{job="airflow", task_id="ingest_products"} |= "lock timeout"'),
            loki("cause", '{job="postgres"} |= "still waiting for" |= "holding the lock"'),
            loki("cause", '{job="postgres"} |= "connection authorized" |= "application_name=nightly_export"'),
        ],
    ),
    Fault(
        name="country_missing",
        kind="silent",
        root_cause="The customers file arrived with about 40% of countries blank.",
        root_object="raw.customers",
        affects="marts.daily_revenue",
        inject=blank_countries,
        evidence=[
            profile("cause", "raw.customers", "nulls_country > 0.2"),
            profile("symptom", "staging.order_lines", "nulls_country > 0.2"),
            prom("cause", 'pipeline_column_null_fraction{table="raw.customers",column="country"} > 0.2'),
        ],
    ),
    Fault(
        name="orders_file_stale",
        kind="silent",
        root_cause="The orders file was missing its most recent three days.",
        root_object="raw.orders",
        affects="marts.daily_revenue",
        inject=stale_orders,
        evidence=[
            profile("cause", "raw.orders", "days_old_order_date > 2"),
            profile("symptom", "marts.daily_revenue", "days_old_order_date > 2"),
        ],
    ),
    Fault(
        name="orders_delivered_twice",
        kind="silent",
        root_cause="The orders file contained every order twice.",
        root_object="raw.orders",
        affects="marts.daily_revenue",
        inject=repeat_orders,
        evidence=[
            profile("cause", "raw.orders", f"rows > {landing.DAYS * landing.ORDERS_PER_DAY}"),
            prom("cause", f'pipeline_table_rows{{table="raw.orders"}} > {landing.DAYS * landing.ORDERS_PER_DAY}'),
            profile("symptom", "marts.fct_orders", "avg_revenue > 400"),
        ],
    ),
    Fault(
        name="prices_in_cents",
        kind="silent",
        root_cause="The order_items file switched unit_price from dollars to cents.",
        root_object="raw.order_items",
        affects="marts.daily_revenue",
        inject=prices_in_cents,
        evidence=[
            profile("cause", "raw.order_items", "avg_unit_price > 1000"),
            profile("symptom", "marts.fct_orders", "avg_revenue > 1000"),
        ],
    ),
    Fault(
        name="model_drops_guests",
        kind="silent",
        root_cause="A change to fct_orders filtered out orders with no country.",
        root_object="marts.fct_orders",
        affects="marts.daily_revenue",
        inject=lambda: deploy(
            "dbt/models/fct_orders.sql", "group by 1", "where country is not null\ngroup by 1", "Tidy up fct_orders"
        ),
        evidence=[
            loki("cause", '{job="deploys"} | json | file="dbt/models/fct_orders.sql" |= "country is not null"'),
            profile("symptom", "marts.fct_orders", "rows < 11600"),
        ],
    ),
    Fault(
        name="customer_skew",
        kind="performance",
        root_cause="One customer, C00042, owns about 65% of orders, so one Spark task does most of the work.",
        root_object="raw.orders",
        affects="staging.order_lines",
        inject=one_huge_customer,
        evidence=[
            loki("symptom", '{job="pipeline"} | json | event="spark_stage" | tasks > 1 | largest_task_share > 0.5'),
            profile("cause", "raw.orders", 'top_customer_id="C00042" | top_share_customer_id > 0.3'),
        ],
    ),
    Fault(
        name="broadcast_join_disabled",
        kind="performance",
        root_cause="A settings change turned off the broadcast join with customers.",
        root_object="settings.yml",
        affects="staging.order_lines",
        inject=lambda: deploy(
            "settings.yml", "broadcast_customers: true", "broadcast_customers: false", "Adjust Spark settings"
        ),
        evidence=[
            loki("cause", '{job="deploys"} | json | file="settings.yml" |= "broadcast_customers: false"'),
            loki("symptom", '{job="pipeline"} | json | event="spark_plan" | joins!~".*Broadcast.*"'),
        ],
    ),
    Fault(
        name="full_history_scan",
        kind="performance",
        root_cause="A settings change stopped Spark from filtering orders at the source, so it reads a full year.",
        root_object="settings.yml",
        affects="staging.order_lines",
        inject=lambda: deploy(
            "settings.yml", "prune_orders_at_source: true", "prune_orders_at_source: false", "Adjust read options"
        ),
        evidence=[
            loki("cause", '{job="deploys"} | json | file="settings.yml" |= "prune_orders_at_source: false"'),
            loki("symptom", '{job="pipeline"} | json | event="spark_stage" | input_records = 73000'),
        ],
    ),
]
BY_NAME = {f.name: f for f in FAULTS}
