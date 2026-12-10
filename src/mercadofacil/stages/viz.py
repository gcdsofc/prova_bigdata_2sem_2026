"""Estagio viz: dataset do dashboard com participacao percentual de cada categoria."""
from __future__ import annotations

from ..common import StageError, money, read_csv, require_file, write_csv


def compute(input_path: str) -> list[tuple[str, float, int, float]]:
    src = require_file(input_path, "top_categories.csv")
    rows = read_csv(src)
    if rows and not {"category", "revenue", "rank"} <= set(rows[0]):
        raise StageError("entrada sem colunas category,revenue,rank")
    parsed = [(r["category"], float(r["revenue"]), int(r["rank"])) for r in rows]
    total = sum(rev for _, rev, _ in parsed)
    out = [
        (cat, rev, rnk, (rev / total * 100.0) if total else 0.0)
        for cat, rev, rnk in parsed
    ]
    out.sort(key=lambda t: t[2])
    return out


def run(input_path: str, output_path: str) -> None:
    rows = [(c, money(r), k, money(p)) for c, r, k, p in compute(input_path)]
    write_csv(output_path, ["category", "revenue", "rank", "pct_share"], rows)
