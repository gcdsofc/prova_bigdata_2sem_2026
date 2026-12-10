"""Testes de unidade: MapReduce, round-trip do catalogo NoSQL (propriedade) e NLP."""
import json
from collections import Counter

from hypothesis import given, settings
from hypothesis import strategies as st

from mercadofacil.stages import nlp, nosql, wordcount


# ----------------------------- MapReduce --------------------------------------
def test_fases_mapreduce():
    assert list(wordcount.mapper("a b  a")) == [("a", 1), ("b", 1), ("a", 1)]
    assert wordcount.combiner([("a", 1), ("a", 1), ("b", 1)]) == {"a": 2, "b": 1}
    parts = wordcount.map_task(["x y x"], num_reducers=2)
    assert sorted(kv for p in parts for kv in p) == [("x", 2), ("y", 1)]
    assert wordcount.reduce_task([("a", 1), ("a", 2), ("b", 1)]) == [("a", 3), ("b", 1)]


@given(st.lists(st.text(alphabet="abcAB \t", max_size=20), max_size=30),
       st.integers(1, 5), st.integers(1, 4))
@settings(max_examples=60, deadline=None)
def test_mapreduce_equivale_counter(lines, mappers, reducers):
    got = wordcount.mapreduce_wordcount(lines, mappers, reducers, parallel=False)
    exp = Counter(w for l in lines for w in l.split())
    assert got == sorted(exp.items(), key=lambda kv: (-kv[1], kv[0]))


# ----------------------------- NoSQL round-trip ------------------------------
produto = st.fixed_dictionaries({
    "product_id": st.one_of(st.integers(0, 10**9), st.integers(0, 10**9).map(str)),
    "category": st.text(max_size=12),
    "brand": st.text(max_size=12),
    "price": st.one_of(
        st.floats(min_value=0, max_value=1e7, allow_nan=False, allow_infinity=False),
        st.integers(0, 10**6)),
    "title": st.text(max_size=30),
})


@given(st.lists(produto, max_size=25))
@settings(max_examples=150, deadline=None)
def test_roundtrip_parse_print(produtos):
    x = json.dumps(produtos)
    parsed = nosql.parse(x)
    assert nosql.parse(nosql.print_catalog(parsed)) == parsed


def test_parser_normaliza_tipos_e_ordem():
    x = '[{"title": "t", "price": 10, "brand": "b", "category": "c", "product_id": "7"}]'
    [p] = nosql.parse(x)
    assert list(p) == ["product_id", "category", "brand", "price", "title"]
    assert p["product_id"] == 7 and isinstance(p["product_id"], int)
    assert p["price"] == 10.0 and isinstance(p["price"], float)


def test_roundtrip_na_amostra(amostra):
    x = (amostra / "products.json").read_text(encoding="utf-8")
    assert nosql.parse(nosql.print_catalog(nosql.parse(x))) == nosql.parse(x)


def test_agregacao_documentos():
    col = nosql.DocumentCollection("p")
    col.insert_many([{"id": 1, "c": "b"}, {"id": 2, "c": "a"}, {"id": 3, "c": "b"}], key_field="id")
    res = col.aggregate([{"$group": {"_id": "$c", "n": {"$sum": 1}}}, {"$sort": {"_id": 1}}])
    assert res == [{"_id": "a", "n": 1}, {"_id": "b", "n": 2}]
    assert col.count_documents({"c": "b"}) == 2


# ----------------------------- NLP --------------------------------------------
def test_sentimento_regras():
    assert nlp.sentiment("produto excelente adorei".split()) == "pos"
    assert nlp.sentiment("nao recomendo".split()) == "neu"  # 1 x 1 -> empate
    assert nlp.sentiment("pessimo quebrou nao recomendo".split()) == "neg"
    assert nlp.sentiment([]) == "neu"
