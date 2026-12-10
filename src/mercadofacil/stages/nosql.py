"""Estagio nosql: catalogo modelado como **banco de documentos**.

Cada produto e um documento autocontido (estilo MongoDB/DocumentDB), guardado
numa colecao indexada pela chave ``product_id`` (o ``_id``). A contagem por
categoria e feita como um *aggregation pipeline* (``$group`` + ``$sort``),
executado pela propria colecao, e nao com um laco ad hoc sobre a lista.

Tambem expoe o par ``parse``/``print_catalog`` com a propriedade de
round-trip ``parse(print_catalog(parse(x))) == parse(x)``.
"""
from __future__ import annotations

import json
from collections import OrderedDict
from typing import Any, Iterable

from ..common import require_file, write_json

FIELDS = ("product_id", "category", "brand", "price", "title")


# ----------------------------- parser / printer ------------------------------
def _normalize(doc: dict) -> "OrderedDict[str, Any]":
    if not isinstance(doc, dict):
        raise ValueError("produto deve ser um objeto JSON")
    missing = [f for f in FIELDS if f not in doc]
    if missing:
        raise ValueError(f"produto sem campos obrigatorios: {missing}")
    return OrderedDict(
        (
            ("product_id", int(doc["product_id"])),
            ("category", str(doc["category"])),
            ("brand", str(doc["brand"])),
            ("price", float(doc["price"])),
            ("title", str(doc["title"])),
        )
    )


def parse(text: str) -> list["OrderedDict[str, Any]"]:
    """Le o catalogo (array JSON) normalizando tipos e ordem de campos."""
    data = json.loads(text)
    if not isinstance(data, list):
        raise ValueError("catalogo deve ser um array JSON")
    return [_normalize(d) for d in data]


def print_catalog(products: Iterable[dict]) -> str:
    """Serializa o catalogo como array JSON, na ordem canonica de campos."""
    docs = [_normalize(p) for p in products]
    return json.dumps(docs, ensure_ascii=False, indent=2) + "\n"


# ----------------------------- document store --------------------------------
class DocumentCollection:
    """Colecao de documentos em memoria com chave primaria e agregacao."""

    def __init__(self, name: str, key: str = "_id"):
        self.name = name
        self.key = key
        self._docs: "OrderedDict[Any, dict]" = OrderedDict()

    def insert_many(self, docs: Iterable[dict], key_field: str) -> int:
        n = 0
        for d in docs:
            doc = dict(d)
            doc[self.key] = doc[key_field]
            self._docs[doc[self.key]] = doc  # upsert por chave primaria
            n += 1
        return n

    def find(self, flt: dict | None = None) -> list[dict]:
        flt = flt or {}
        return [d for d in self._docs.values() if all(d.get(k) == v for k, v in flt.items())]

    def count_documents(self, flt: dict | None = None) -> int:
        return len(self.find(flt))

    def aggregate(self, pipeline: list[dict]) -> list[dict]:
        """Suporta os estagios ``$match``, ``$group`` (com ``$sum``) e ``$sort``."""
        docs: list[dict] = list(self._docs.values())
        for stage in pipeline:
            (op, spec), = stage.items()
            if op == "$match":
                docs = [d for d in docs if all(d.get(k) == v for k, v in spec.items())]
            elif op == "$group":
                group_field = spec["_id"].lstrip("$")
                accs = {k: v for k, v in spec.items() if k != "_id"}
                groups: "OrderedDict[Any, dict]" = OrderedDict()
                for d in docs:
                    gid = d.get(group_field)
                    g = groups.setdefault(gid, {"_id": gid, **{k: 0 for k in accs}})
                    for out, acc in accs.items():
                        (aop, arg), = acc.items()
                        if aop != "$sum":
                            raise ValueError(f"acumulador nao suportado: {aop}")
                        g[out] += d.get(arg.lstrip("$"), 0) if isinstance(arg, str) else arg
                docs = list(groups.values())
            elif op == "$sort":
                for field, direction in reversed(list(spec.items())):
                    docs.sort(key=lambda d: d.get(field), reverse=direction < 0)
            else:
                raise ValueError(f"estagio nao suportado: {op}")
        return docs


def load_catalog(input_path: str) -> DocumentCollection:
    src = require_file(input_path, "products.json")
    products = parse(src.read_text(encoding="utf-8"))
    col = DocumentCollection("products")
    col.insert_many(products, key_field="product_id")
    return col


def compute(input_path: str) -> dict[str, int]:
    col = load_catalog(input_path)
    result = col.aggregate([
        {"$group": {"_id": "$category", "quantidade": {"$sum": 1}}},
        {"$sort": {"_id": 1}},
    ])
    return {r["_id"]: int(r["quantidade"]) for r in result}


def run(input_path: str, output_path: str) -> None:
    write_json(output_path, compute(input_path))
