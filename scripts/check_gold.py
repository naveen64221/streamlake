"""Print the gold totals; exit 1 if the gold layer is missing or empty (used by CI)."""

import json
import sys
from pathlib import Path

import duckdb

lake = Path(sys.argv[1] if len(sys.argv) > 1 else "lake")
orders = lake / "gold" / "fct_orders.parquet"
if not orders.exists():
    sys.exit(f"missing {orders}")
sql = f"select count(*), round(coalesce(sum(revenue), 0), 2) from '{orders.as_posix()}'"
n, revenue = duckdb.sql(sql).fetchall()[0]
print(json.dumps({"orders": n, "revenue": revenue,
                  "metrics": json.loads((lake / "metrics" / "last_run.json").read_text())}, indent=2))
sys.exit(0 if n > 0 else 1)
