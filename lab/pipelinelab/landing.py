"""Generates the files the shop's source systems deliver. Same seed, same files."""

import csv
import random
from datetime import date, timedelta
from pathlib import Path

LANDING = Path("/work/landing")
DAYS, ORDERS_PER_DAY, CUSTOMERS, PRODUCTS = 365, 200, 5000, 300
COUNTRIES = ["US", "MX", "BR", "DE", "FR", "JP"]


def generate(today=None, seed=7):
    rng, today = random.Random(seed), today or date.today()
    customers = [
        {"customer_id": f"C{i:05}", "country": rng.choice(COUNTRIES), "segment": rng.choice(["home", "business"])}
        for i in range(CUSTOMERS)
    ]
    products = [{"product_id": f"P{i:04}", "category": rng.choice("ABCDE")} for i in range(PRODUCTS)]
    orders, items = [], []
    for n in range(DAYS * ORDERS_PER_DAY):
        order_id = f"O{n:07}"
        day = today - timedelta(days=DAYS - 1 - n // ORDERS_PER_DAY)
        guest = rng.random() < 0.08
        orders.append(
            {
                "order_id": order_id,
                "customer_id": "" if guest else f"C{rng.randrange(CUSTOMERS):05}",
                "order_ts": f"{day}T{rng.randrange(24):02}:{rng.randrange(60):02}:00",
                "order_date": str(day),
            }
        )
        for product in rng.sample(range(PRODUCTS), 2):
            items.append(
                {
                    "order_id": order_id,
                    "product_id": f"P{product:04}",
                    "quantity": rng.randint(1, 4),
                    "unit_price": f"{rng.uniform(5, 95):.2f}",
                }
            )
    for name, rows in {"customers": customers, "products": products, "orders": orders, "order_items": items}.items():
        write(name, rows)


def read(name):
    with (LANDING / f"{name}.csv").open(newline="") as f:
        return list(csv.DictReader(f))


def write(name, rows):
    LANDING.mkdir(parents=True, exist_ok=True)
    with (LANDING / f"{name}.csv").open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
