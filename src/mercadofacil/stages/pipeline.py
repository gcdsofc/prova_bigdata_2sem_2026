"""Estagio pipeline: executa os estagios anteriores sobre o diretorio bruto.

Os artefatos intermediarios ficam num diretorio temporario com os mesmos nomes
do contrato (``revenue_by_category.csv`` -> ``top_categories.csv`` -> ...), de
modo que cada etapa consome exatamente o que a anterior gravou. Uma unica
SparkSession e reaproveitada por ``stream``, ``rdd`` e ``sql``.

Se a variavel de ambiente ``MF_PIPELINE_KEEP`` apontar para um diretorio, os
intermediarios sao copiados para la (util para alimentar a API).
"""
from __future__ import annotations

import json
import os
import shutil
import tempfile
from pathlib import Path

from ..common import read_csv, require_dir, write_json
from . import dw, ml, nlp, nosql, rdd, sql, stream, viz, wordcount


def compute(input_dir: str, work: Path) -> dict:
    d = require_dir(input_dir)

    wordcount.run(str(d / "titles.txt"), str(work / "wordcount.csv"))
    stream.run(str(d / "events.jsonl"), str(work / "event_counts.csv"))
    nosql.run(str(d / "products.json"), str(work / "catalog_query.json"))
    rdd.run(str(d / "events.jsonl"), str(work / "revenue_by_user.csv"))
    sql.run(str(d), str(work / "revenue_by_category.csv"))
    ml.run(str(d / "features.parquet"), str(work / "ml_metrics.json"))
    nlp.run(str(d / "reviews.jsonl"), str(work / "sentiment.csv"))
    dw.run(str(work / "revenue_by_category.csv"), str(work / "top_categories.csv"))
    viz.run(str(work / "top_categories.csv"), str(work / "dashboard_dataset.csv"))

    event_counts = {r["event_type"]: int(r["count"]) for r in read_csv(work / "event_counts.csv")}
    catalog = json.loads((work / "catalog_query.json").read_text(encoding="utf-8"))
    usuarios = len(read_csv(work / "revenue_by_user.csv"))
    top = sorted(read_csv(work / "top_categories.csv"), key=lambda r: int(r["rank"]))
    ranked = [r["category"] for r in top]
    accuracy = json.loads((work / "ml_metrics.json").read_text(encoding="utf-8"))["accuracy"]
    sentiment_counts = {"neg": 0, "neu": 0, "pos": 0}
    for r in read_csv(work / "sentiment.csv"):
        sentiment_counts[r["sentiment"]] += 1

    return {
        "event_counts": event_counts,
        "products_por_categoria": catalog,
        "usuarios_com_receita": usuarios,
        "categorias_ranqueadas": ranked,
        "top_category": ranked[0] if ranked else None,
        "ml_accuracy": float(accuracy),
        "sentiment_counts": sentiment_counts,
    }


def run(input_dir: str, output_path: str) -> None:
    work = Path(tempfile.mkdtemp(prefix="mf-pipeline-"))
    try:
        summary = compute(input_dir, work)
        write_json(work / "pipeline_summary.json", summary)
        write_json(output_path, summary)
        keep = os.environ.get("MF_PIPELINE_KEEP")
        if keep:
            Path(keep).mkdir(parents=True, exist_ok=True)
            for f in work.iterdir():
                shutil.copy2(f, Path(keep) / f.name)
    finally:
        shutil.rmtree(work, ignore_errors=True)
