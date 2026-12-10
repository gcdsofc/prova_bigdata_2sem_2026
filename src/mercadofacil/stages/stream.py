"""Estagio stream: contagem de eventos por tipo com Spark Structured Streaming.

O ``events.jsonl`` e tratado como um **fluxo**: as linhas sao entregues em
pedacos (arquivos) num diretorio monitorado, como mensagens chegando de um
topico Kafka. O Spark consome um arquivo por micro-lote
(``maxFilesPerTrigger=1``), mantem o estado da agregacao entre os lotes
(``outputMode("complete")``, com checkpoint) e, depois de consumir tudo, o
resultado acumulado da tabela de saida e gravado em ``event_counts.csv``.

Para trocar a fonte por Kafka bastaria
``spark.readStream.format("kafka").option("subscribe", "events")`` e
``from_json(value)``: o restante da consulta nao muda.
"""
from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from ..common import get_spark, require_file, write_csv

MIN_CHUNK_LINES = 20   # linhas minimas por arquivo entregue ao stream
MAX_MICRO_BATCHES = 8  # limita o n. de micro-lotes em entradas grandes

EVENT_SCHEMA_DDL = (
    "event_id STRING, user_id LONG, product_id LONG, event_type STRING, "
    "price DOUBLE, ts LONG"
)


def _chunk_size(src: Path) -> int:
    """20 linhas por pedaco na amostra; em arquivos grandes, no maximo 8 micro-lotes.

    Cada micro-lote tem custo fixo (planejamento + checkpoint de estado, ~0,5 s);
    com 5 M eventos, pedacos de 20 linhas seriam 250 mil micro-lotes.
    """
    with src.open("rb") as fh:
        total = sum(1 for _ in fh)
    return max(MIN_CHUNK_LINES, -(-total // MAX_MICRO_BATCHES))


def _feed_source(src: Path, source_dir: Path, chunk_lines: int) -> int:
    """Simula o produtor: grava o arquivo em pedacos ordenados no diretorio fonte."""
    n = 0
    buf: list[str] = []
    with src.open("r", encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            buf.append(line if line.endswith("\n") else line + "\n")
            if len(buf) >= chunk_lines:
                (source_dir / f"part-{n:06d}.json").write_text("".join(buf), encoding="utf-8")
                n, buf = n + 1, []
    if buf:
        (source_dir / f"part-{n:06d}.json").write_text("".join(buf), encoding="utf-8")
        n += 1
    return n


def compute(input_path: str, chunk_lines: int | None = None) -> list[tuple[str, int]]:
    src = require_file(input_path, "events.jsonl")
    spark = get_spark()
    work = Path(tempfile.mkdtemp(prefix="mf-stream-"))
    try:
        source_dir = work / "source"
        source_dir.mkdir()
        _feed_source(src, source_dir, chunk_lines or _chunk_size(src))

        events = (
            spark.readStream.schema(EVENT_SCHEMA_DDL)
            .option("maxFilesPerTrigger", 1)
            .json(str(source_dir))
        )
        counts = events.groupBy("event_type").count()
        query = (
            counts.writeStream.outputMode("complete")
            .format("memory")
            .queryName("event_counts_stream")
            .option("checkpointLocation", str(work / "checkpoint"))
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        if query.exception() is not None:
            raise RuntimeError(str(query.exception()))
        rows = spark.sql(
            "SELECT event_type, `count` FROM event_counts_stream "
            "WHERE event_type IS NOT NULL ORDER BY event_type"
        ).collect()
        spark.catalog.dropTempView("event_counts_stream")
        return [(r["event_type"], int(r["count"])) for r in rows]
    finally:
        shutil.rmtree(work, ignore_errors=True)


def run(input_path: str, output_path: str) -> None:
    write_csv(output_path, ["event_type", "count"], compute(input_path))
