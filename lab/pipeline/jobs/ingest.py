"""Load one landing file into its raw table."""

import sys
from pathlib import Path

from pipeline import telemetry, warehouse

table = sys.argv[1]
path = Path("/work/landing") / f"{table}.csv"
rows = warehouse.load_csv(path, "raw", table)
print(f"Loaded {rows} rows from {path} into raw.{table}")
telemetry.emit("ingest", table=f"raw.{table}", rows=rows, file=path.name, file_bytes=path.stat().st_size)
