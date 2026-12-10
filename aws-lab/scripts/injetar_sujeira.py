"""Injeta registros invalidos conhecidos numa copia da camada raw (teste local da silver).

O dataset gerado por ``gerar_dados.py`` e limpo; para exercitar cada regra da
silver, este script ACRESCENTA uma linha invalida por regra (nunca altera as
originais). Uso::

    python aws-lab/scripts/injetar_sujeira.py <dir_raw>
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

EVENTOS_SUJOS = [
    '{"event_id": "evt-bad-json", "user_id": 1000,',                                      # E1
    json.dumps({"event_id": None, "user_id": 1001, "product_id": 2000, "event_type": "view", "price": 10.0, "ts": 1704067200}),   # E2
    json.dumps({"event_id": "evt-x-01", "user_id": "abc", "product_id": 2000, "event_type": "view", "price": 10.0, "ts": 1704067200}),  # E3
    json.dumps({"event_id": "evt-x-02", "user_id": 1002, "product_id": 2000, "event_type": "refund", "price": 10.0, "ts": 1704067200}),  # E4
    json.dumps({"event_id": "evt-x-03", "user_id": 1003, "product_id": 2000, "event_type": "purchase", "price": -5.0, "ts": 1704067200}),  # E5
    json.dumps({"event_id": "evt-x-04", "user_id": 1003, "product_id": 2000, "event_type": "purchase", "price": 0, "ts": 1704067200}),     # E5
]


def main(raw_dir: str) -> int:
    raw = Path(raw_dir)
    ev = raw / "events.jsonl"
    linhas = ev.read_text(encoding="utf-8").splitlines()
    # E6: duplica o primeiro evento (mesmo event_id), com ts posterior.
    dup = json.loads(linhas[0])
    dup["ts"] += 1
    with ev.open("a", encoding="utf-8", newline="\n") as fh:
        for l in EVENTOS_SUJOS + [json.dumps(dup)]:
            fh.write(l + "\n")

    with (raw / "reviews.jsonl").open("a", encoding="utf-8", newline="\n") as fh:
        fh.write(json.dumps({"review_id": "rev-x-01", "product_id": 2000, "rating": 9, "text": "x"}) + "\n")

    prods = json.loads((raw / "products.json").read_text(encoding="utf-8"))
    prods.append({"product_id": 999999, "category": "casa", "brand": "acme", "price": -1, "title": "t"})
    prods.append(dict(prods[0]))  # duplicata de product_id
    (raw / "products.json").write_text(json.dumps(prods, indent=2), encoding="utf-8")
    print(f"[sujeira] injetados: events={len(EVENTOS_SUJOS) + 1} reviews=1 products=2 em {raw}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
