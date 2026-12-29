"""All warehouse access for the pipeline.

To move to another warehouse, reimplement this module and add a dbt profile target.
"""

import csv
import os

import psycopg2
from psycopg2 import sql

HOST = os.environ.get("WAREHOUSE_HOST", "postgres")
DATABASE = os.environ.get("WAREHOUSE_DB", "shop")
NAMESPACE = f"postgres://{HOST}:5432"


def connect(user="shop_owner", application_name="pipeline"):
    return psycopg2.connect(
        host=HOST, dbname=DATABASE, user=user, password=user, application_name=application_name
    )


def spark_options(user="spark_user"):
    return {
        "url": f"jdbc:postgresql://{HOST}:5432/{DATABASE}",
        "user": user,
        "password": user,
        "driver": "org.postgresql.Driver",
    }


def columns(cur, schema, table):
    cur.execute(
        "select column_name, data_type from information_schema.columns"
        " where table_schema = %s and table_name = %s order by ordinal_position",
        (schema, table),
    )
    return cur.fetchall()


def load_csv(path, schema, table):
    """Replace a raw table's rows, following whatever columns the file has."""
    target = sql.Identifier(schema, table)
    with open(path, newline="") as f, connect() as conn, conn.cursor() as cur:
        header = next(csv.reader(f))
        existing = [name for name, _ in columns(cur, schema, table)]
        for name in header:
            if name not in existing:
                cur.execute(sql.SQL("alter table {} add column {} text").format(target, sql.Identifier(name)))
        for name in existing:
            if name not in header:
                cur.execute(sql.SQL("alter table {} drop column {}").format(target, sql.Identifier(name)))
        cur.execute(sql.SQL("truncate {}").format(target))
        f.seek(0)
        cur.copy_expert(
            sql.SQL("copy {} ({}) from stdin with (format csv, header true)").format(
                target, sql.SQL(", ").join(map(sql.Identifier, header))
            ),
            f,
        )
        return cur.rowcount


def profile(schema, table):
    """Row count, null shares, latest dates, averages, and the most common value of each id."""
    target = sql.Identifier(schema, table)
    with connect() as conn, conn.cursor() as cur:
        cols = columns(cur, schema, table)
        parts, names = [sql.SQL("count(*)")], ["rows"]
        for name, kind in cols:
            col = sql.Identifier(name)
            parts.append(sql.SQL("coalesce(avg(({} is null)::int), 0)").format(col))
            names.append(f"nulls_{name}")
            if name.endswith("_id"):
                parts.append(sql.SQL("count(distinct {})").format(col))
                names.append(f"distinct_{name}")
            if name.endswith("_date"):
                parts.append(sql.SQL("extract(epoch from max({}::date)::timestamp) / 86400").format(col))
                names.append(f"latest_day_{name}")
            if name in ("unit_price", "revenue"):
                parts.append(sql.SQL("avg(nullif({}::text, '')::numeric)").format(col))
                names.append(f"avg_{name}")
        cur.execute(sql.SQL("select {} from {}").format(sql.SQL(", ").join(parts), target))
        facts = {n: float(v or 0) for n, v in zip(names, cur.fetchone())}
        for name in [n for n, _ in cols if n.endswith("_id")]:
            cur.execute(
                sql.SQL("select {0}, count(*) from {1} where {0} is not null group by 1 order by 2 desc, 1 limit 1").format(
                    sql.Identifier(name), target
                )
            )
            top = cur.fetchone()
            if top:
                facts[f"top_{name}"], facts[f"top_share_{name}"] = top[0], round(top[1] / facts["rows"], 4)
        return facts
