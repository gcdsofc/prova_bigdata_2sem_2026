"""Estagio rdd: receita por usuario com a API de baixo nivel do Spark (RDD).

Transformacoes: ``textFile -> map(json.loads) -> filter(purchase) ->
map((user_id, price)) -> reduceByKey(add) -> sortByKey``.
Acao: ``collect``. Nenhum DataFrame/SQL e usado aqui.
"""
from __future__ import annotations

import json
from operator import add

from ..common import get_spark, money, require_file, write_csv


def _parse(line: str):
    return json.loads(line)


def compute(input_path: str) -> list[tuple[int, float]]:
    src = require_file(input_path, "events.jsonl")
    sc = get_spark().sparkContext
    lines = sc.textFile(str(src.resolve()))
    revenue = (
        lines.filter(lambda l: l.strip() != "")              # transformacao
        .map(_parse)                                         # transformacao
        .filter(lambda e: e.get("event_type") == "purchase")  # transformacao
        .map(lambda e: (int(e["user_id"]), float(e["price"])))  # par chave-valor
        .reduceByKey(add)                                    # agregacao com shuffle
        .sortByKey(ascending=True)                           # ordenacao numerica
    )
    return revenue.collect()                                 # acao


def run(input_path: str, output_path: str) -> None:
    rows = [(uid, money(rev)) for uid, rev in compute(input_path)]
    write_csv(output_path, ["user_id", "revenue"], rows)
