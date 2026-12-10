"""Estagio nlp: tokenizacao por espaco e sentimento por lexico."""
from __future__ import annotations

import json

from ..common import require_file, write_csv

POSITIVE = frozenset(
    "excelente adorei recomendo otima rapida satisfeito perfeito funcionou "
    "bem gostei muito bastante super qualidade".split()
)
NEGATIVE = frozenset(
    "pessimo quebrou nao ruim defeito horrivel decepcionado fraco perda".split()
)


def tokenize(text: str) -> list[str]:
    return (text or "").split()


def sentiment(tokens: list[str]) -> str:
    pos = sum(1 for t in tokens if t in POSITIVE)
    neg = sum(1 for t in tokens if t in NEGATIVE)
    if pos > neg:
        return "pos"
    if neg > pos:
        return "neg"
    return "neu"


def compute(input_path: str) -> list[tuple[str, int, str]]:
    src = require_file(input_path, "reviews.jsonl")
    rows = []
    with src.open("r", encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            r = json.loads(line)
            toks = tokenize(r.get("text", ""))
            rows.append((str(r["review_id"]), len(toks), sentiment(toks)))
    rows.sort(key=lambda t: t[0])
    return rows


def run(input_path: str, output_path: str) -> None:
    write_csv(output_path, ["review_id", "tokens", "sentiment"], compute(input_path))
