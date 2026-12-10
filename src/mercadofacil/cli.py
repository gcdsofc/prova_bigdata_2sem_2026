"""Ponto de entrada do ./run.sh: despacha o estagio pedido."""
from __future__ import annotations

import argparse
import sys
import traceback

from .common import StageError, stop_spark

STAGES = (
    "wordcount", "stream", "nosql", "rdd", "sql", "ml",
    "nlp", "dw", "viz", "pipeline", "api",
)


def _runner(stage: str):
    """Importa sob demanda (estagios sem Spark nao pagam o import do pyspark)."""
    if stage == "wordcount":
        from .stages.wordcount import run
    elif stage == "stream":
        from .stages.stream import run
    elif stage == "nosql":
        from .stages.nosql import run
    elif stage == "rdd":
        from .stages.rdd import run
    elif stage == "sql":
        from .stages.sql import run
    elif stage == "ml":
        from .stages.ml import run
    elif stage == "nlp":
        from .stages.nlp import run
    elif stage == "dw":
        from .stages.dw import run
    elif stage == "viz":
        from .stages.viz import run
    elif stage == "pipeline":
        from .stages.pipeline import run
    else:  # pragma: no cover - protegido pelo parser
        raise StageError(f"estagio desconhecido: {stage}")
    return run


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="run.sh", description="Pipeline MercadoFacil")
    p.add_argument("stage", choices=STAGES, help="estagio a executar")
    p.add_argument("--input", required=True, help="arquivo ou diretorio de entrada")
    p.add_argument("--output", help="arquivo de saida (exceto api)")
    p.add_argument("--port", type=int, default=8000, help="porta da api (padrao 8000)")
    p.add_argument("--host", default="0.0.0.0", help="interface da api (padrao 0.0.0.0)")
    return p


def main(argv=None) -> int:
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:  # argparse: estagio desconhecido / argumento faltando
        return int(exc.code or 2) if exc.code != 0 else 0

    try:
        if args.stage == "api":
            from .api import serve

            serve(args.input, host=args.host, port=args.port)
            return 0
        if not args.output:
            raise StageError("--output e obrigatorio para este estagio")
        _runner(args.stage)(args.input, args.output)
        return 0
    except StageError as exc:
        print(f"[erro] {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    except Exception:  # falha de execucao inesperada
        traceback.print_exc()
        return 1
    finally:
        stop_spark()


if __name__ == "__main__":
    sys.exit(main())
