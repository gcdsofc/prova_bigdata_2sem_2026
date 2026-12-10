"""Utilitarios compartilhados: escrita de CSV/JSON no formato do contrato e SparkSession."""
from __future__ import annotations

import csv
import json
import os
import tempfile
from pathlib import Path
from typing import Iterable, Sequence


class StageError(Exception):
    """Erro de execucao de um estagio (vira codigo de saida != 0)."""


def money(x: float) -> str:
    """Formata valor monetario/percentual com exatamente 2 casas decimais."""
    # +0.0 evita "-0.00" quando o resultado e um zero negativo de ponto flutuante.
    return f"{float(x) + 0.0:.2f}"


def ensure_parent(path: str | os.PathLike) -> Path:
    p = Path(path)
    if p.parent and not p.parent.exists():
        p.parent.mkdir(parents=True, exist_ok=True)
    return p


def write_csv(path: str | os.PathLike, header: Sequence[str], rows: Iterable[Sequence]) -> None:
    """CSV UTF-8, separador ',', cabecalho, quebra de linha '\\n', sem indice."""
    p = ensure_parent(path)
    with p.open("w", encoding="utf-8", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(header)
        for row in rows:
            w.writerow(row)


def read_csv(path: str | os.PathLike) -> list[dict]:
    with Path(path).open("r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def dumps_json(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True, indent=2)


def write_json(path: str | os.PathLike, obj) -> None:
    """JSON UTF-8 com chaves ordenadas."""
    p = ensure_parent(path)
    with p.open("w", encoding="utf-8", newline="\n") as fh:
        fh.write(dumps_json(obj))
        fh.write("\n")


def require_file(path: str | os.PathLike, name: str | None = None) -> Path:
    p = Path(path)
    if p.is_dir() and name:
        p = p / name
    if not p.is_file():
        raise StageError(f"arquivo de entrada nao encontrado: {p}")
    return p


def require_dir(path: str | os.PathLike) -> Path:
    p = Path(path)
    if not p.is_dir():
        raise StageError(f"diretorio de entrada nao encontrado: {p}")
    return p


# ---------------------------------------------------------------------------
# Spark
# ---------------------------------------------------------------------------
_SPARK = None


def get_spark(app_name: str = "mercadofacil"):
    """SparkSession local, sem UI e sem rede, reaproveitada no mesmo processo."""
    global _SPARK
    if _SPARK is not None:
        return _SPARK
    from pyspark.sql import SparkSession

    tmp = tempfile.mkdtemp(prefix="mf-spark-")
    _SPARK = (
        SparkSession.builder.master(os.environ.get("SPARK_MASTER", "local[2]"))
        .appName(app_name)
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "2")
        .config("spark.local.dir", tmp)
        .config("spark.sql.warehouse.dir", os.path.join(tmp, "warehouse"))
        .config(
            "spark.driver.extraJavaOptions",
            f"-Dderby.system.home={tmp} -Djava.net.preferIPv4Stack=true",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    _SPARK.sparkContext.setLogLevel("ERROR")
    return _SPARK


def stop_spark() -> None:
    global _SPARK
    if _SPARK is not None:
        _SPARK.stop()
        _SPARK = None
