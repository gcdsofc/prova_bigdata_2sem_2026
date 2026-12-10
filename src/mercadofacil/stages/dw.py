"""Estagio dw: top 5 categorias por receita, via SQL analitico (funcao de janela).

O CSV de entrada e carregado numa tabela fato agregada de um banco SQL embutido
(SQLite, em memoria) e o ranking e feito com ``ROW_NUMBER() OVER (...)``,
como num data warehouse.
"""
from __future__ import annotations

import sqlite3
from decimal import Decimal

from ..common import StageError, money, read_csv, require_file, write_csv

TOP_N = 5

RANK_SQL = """
SELECT category, revenue_cents, rnk FROM (
    SELECT category,
           revenue_cents,
           ROW_NUMBER() OVER (ORDER BY revenue_cents DESC, category ASC) AS rnk
    FROM   fato_receita_categoria
)
WHERE rnk <= ?
ORDER BY rnk
"""


def compute(input_path: str, top_n: int = TOP_N) -> list[tuple[str, float, int]]:
    src = require_file(input_path, "revenue_by_category.csv")
    rows = read_csv(src)
    if rows and not {"category", "revenue"} <= set(rows[0]):
        raise StageError("entrada sem colunas category,revenue")
    con = sqlite3.connect(":memory:")
    try:
        con.execute(
            "CREATE TABLE fato_receita_categoria (category TEXT PRIMARY KEY, revenue_cents INTEGER NOT NULL)"
        )
        # Receita em centavos (inteiro): comparacao de empate exata, sem erro de float.
        con.executemany(
            "INSERT INTO fato_receita_categoria VALUES (?, ?)",
            [(r["category"], int((Decimal(r["revenue"]) * 100).to_integral_value())) for r in rows],
        )
        out = con.execute(RANK_SQL, (top_n,)).fetchall()
    finally:
        con.close()
    return [(cat, cents / 100.0, int(rnk)) for cat, cents, rnk in out]


def run(input_path: str, output_path: str) -> None:
    rows = [(cat, money(rev), rnk) for cat, rev, rnk in compute(input_path)]
    write_csv(output_path, ["category", "revenue", "rank"], rows)
