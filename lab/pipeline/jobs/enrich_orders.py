"""Join orders, items and customers into staging.order_lines."""

import json
from pathlib import Path

import yaml
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from pipeline import telemetry, warehouse
from pipeline.jobs.spark_report import report

settings = yaml.safe_load(Path("/work/pipeline/settings.yml").read_text())

spark = (
    SparkSession.builder.appName("enrich_orders")
    .config("spark.sql.shuffle.partitions", settings["shuffle_partitions"])
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")


def read(table, **options):
    reader = spark.read.format("jdbc").options(**warehouse.spark_options()).options(**options)
    return reader.option("dbtable", table).load()


cutoff = F.date_sub(F.current_date(), settings["lookback_days"]).cast("string")
orders = read("raw.orders", pushDownPredicate=str(settings["prune_orders_at_source"]).lower()).where(
    F.col("order_date") >= cutoff
)
customers = read("raw.customers").select("customer_id", "country", "segment")
if settings["broadcast_customers"]:
    customers = F.broadcast(customers)

by_customer = Window.partitionBy("customer_id").orderBy("order_ts", "order_id")
lines = (
    orders.withColumn("customer_order_number", F.row_number().over(by_customer))
    .join(customers, "customer_id", "left")
    .join(read("raw.order_items"), "order_id")
    .select(
        "order_id",
        "customer_id",
        F.col("order_date").cast("date").alias("order_date"),
        "country",
        "segment",
        "product_id",
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("decimal(12,2)").alias("unit_price"),
        "customer_order_number",
    )
)
lines.write.format("jdbc").options(**warehouse.spark_options()).option("dbtable", "staging.order_lines").option(
    "truncate", "true"
).mode("overwrite").save()

app_id = spark.sparkContext.applicationId
spark.stop()
for event in report(Path("/telemetry/spark-events") / app_id):
    telemetry.emit(**event)
    print(json.dumps({k: v for k, v in event.items() if k != "plan"}))
