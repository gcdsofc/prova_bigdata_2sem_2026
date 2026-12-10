"""Estagio sql: receita por categoria com Spark SQL sobre DataFrames (Parquet)."""
from __future__ import annotations

from ..common import get_spark, money, require_dir, require_file, write_csv

REVENUE_BY_CATEGORY_SQL = """
SELECT p.category            AS category,
       SUM(e.price)          AS revenue
FROM   events   e
JOIN   products p
  ON   e.product_id = p.product_id
WHERE  e.event_type = 'purchase'
GROUP  BY p.category
ORDER  BY p.category
"""


def compute(input_dir: str) -> list[tuple[str, float]]:
    d = require_dir(input_dir)
    ev = require_file(d / "events.parquet")
    pr = require_file(d / "products.parquet")
    spark = get_spark()
    spark.read.parquet(str(ev.resolve())).createOrReplaceTempView("events")
    spark.read.parquet(str(pr.resolve())).createOrReplaceTempView("products")
    rows = spark.sql(REVENUE_BY_CATEGORY_SQL).collect()
    return [(r["category"], float(r["revenue"])) for r in rows]


def run(input_dir: str, output_path: str) -> None:
    rows = [(cat, money(rev)) for cat, rev in compute(input_dir)]
    write_csv(output_path, ["category", "revenue"], rows)
