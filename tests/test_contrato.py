"""Confere cada estagio contra um calculo independente (pandas/stdlib) do enunciado."""
import ast
import json
from collections import Counter

import pandas as pd
import pytest

from conftest import run_stage


def _csv_text(path):
    raw = path.read_bytes()
    assert b"\r\n" not in raw, "quebra de linha deve ser \\n"
    return raw.decode("utf-8")


def _lines(path):
    return _csv_text(path).rstrip("\n").split("\n")


def test_todos_estagios_codigo_zero(outputs):
    codes = ast.literal_eval((outputs / "_codes.txt").read_text())
    assert codes and all(c == 0 for c in codes.values()), codes


def test_wordcount(outputs, amostra):
    words = Counter(w for l in (amostra / "titles.txt").read_text(encoding="utf-8").splitlines() for w in l.split())
    exp = ["word,count"] + [f"{w},{c}" for w, c in sorted(words.items(), key=lambda kv: (-kv[1], kv[0]))]
    assert _lines(outputs / "wordcount.csv") == exp


def test_stream(outputs, amostra):
    ev = pd.read_json(amostra / "events.jsonl", lines=True)
    vc = ev["event_type"].value_counts().sort_index()
    exp = ["event_type,count"] + [f"{k},{v}" for k, v in vc.items()]
    assert _lines(outputs / "event_counts.csv") == exp


def test_nosql(outputs, amostra):
    prods = json.loads((amostra / "products.json").read_text(encoding="utf-8"))
    exp = dict(sorted(Counter(p["category"] for p in prods).items()))
    got_text = (outputs / "catalog_query.json").read_text(encoding="utf-8")
    got = json.loads(got_text)
    assert got == exp
    assert list(got) == sorted(got)


def test_rdd(outputs, amostra):
    ev = pd.read_json(amostra / "events.jsonl", lines=True)
    rev = ev[ev.event_type == "purchase"].groupby("user_id")["price"].sum().sort_index()
    exp = ["user_id,revenue"] + [f"{u},{v:.2f}" for u, v in rev.items()]
    assert _lines(outputs / "revenue_by_user.csv") == exp


def _revenue_by_category(amostra):
    ev = pd.read_parquet(amostra / "events.parquet")
    pr = pd.read_parquet(amostra / "products.parquet")
    m = ev[ev.event_type == "purchase"].merge(pr[["product_id", "category"]], on="product_id")
    return m.groupby("category")["price"].sum().sort_index()


def test_sql(outputs, amostra):
    rev = _revenue_by_category(amostra)
    exp = ["category,revenue"] + [f"{c},{v:.2f}" for c, v in rev.items()]
    assert _lines(outputs / "revenue_by_category.csv") == exp


def test_ml(outputs, amostra):
    from sklearn.model_selection import train_test_split
    from sklearn.tree import DecisionTreeClassifier

    df = pd.read_parquet(amostra / "features.parquet")
    Xtr, Xte, ytr, yte = train_test_split(
        df[["price", "price_ratio", "user_bucket"]], df["converteu"],
        test_size=0.3, random_state=42, shuffle=True)
    acc = round(DecisionTreeClassifier(random_state=42).fit(Xtr, ytr).score(Xte, yte), 4)
    assert json.loads((outputs / "ml_metrics.json").read_text()) == {"accuracy": acc}


POS = set("excelente adorei recomendo otima rapida satisfeito perfeito funcionou bem gostei muito bastante super qualidade".split())
NEG = set("pessimo quebrou nao ruim defeito horrivel decepcionado fraco perda".split())


def test_nlp(outputs, amostra):
    rv = pd.read_json(amostra / "reviews.jsonl", lines=True).sort_values("review_id")
    exp = ["review_id,tokens,sentiment"]
    for _, r in rv.iterrows():
        t = r["text"].split()
        p, n = sum(x in POS for x in t), sum(x in NEG for x in t)
        exp.append(f"{r['review_id']},{len(t)},{'pos' if p > n else 'neg' if n > p else 'neu'}")
    assert _lines(outputs / "sentiment.csv") == exp


def test_dw(outputs, amostra):
    rev = _revenue_by_category(amostra).round(2)
    ordered = sorted(rev.items(), key=lambda kv: (-kv[1], kv[0]))[:5]
    exp = ["category,revenue,rank"] + [f"{c},{v:.2f},{i}" for i, (c, v) in enumerate(ordered, 1)]
    assert _lines(outputs / "top_categories.csv") == exp


def test_viz(outputs):
    top = pd.read_csv(outputs / "top_categories.csv")
    total = top["revenue"].sum()
    exp = ["category,revenue,rank,pct_share"] + [
        f"{r.category},{r.revenue:.2f},{r['rank']},{r.revenue / total * 100:.2f}" for _, r in top.iterrows()
    ]
    assert _lines(outputs / "dashboard_dataset.csv") == exp


def test_pipeline(outputs):
    s = json.loads((outputs / "pipeline_summary.json").read_text(encoding="utf-8"))
    assert sorted(s) == sorted([
        "event_counts", "products_por_categoria", "usuarios_com_receita",
        "categorias_ranqueadas", "top_category", "ml_accuracy", "sentiment_counts"])
    ec = pd.read_csv(outputs / "event_counts.csv")
    assert s["event_counts"] == dict(zip(ec.event_type, ec["count"].astype(int)))
    assert s["products_por_categoria"] == json.loads((outputs / "catalog_query.json").read_text())
    assert s["usuarios_com_receita"] == len(pd.read_csv(outputs / "revenue_by_user.csv"))
    top = pd.read_csv(outputs / "top_categories.csv")
    assert s["categorias_ranqueadas"] == list(top.category)
    assert s["top_category"] == top.category[0]
    assert s["ml_accuracy"] == json.loads((outputs / "ml_metrics.json").read_text())["accuracy"]
    sc = pd.read_csv(outputs / "sentiment.csv")["sentiment"].value_counts().to_dict()
    assert s["sentiment_counts"] == {k: int(sc.get(k, 0)) for k in ("neg", "neu", "pos")}


@pytest.mark.parametrize("args", [
    ["desconhecido", "--input", "x", "--output", "/tmp/x"],
    ["rdd", "--input", "/nao/existe.jsonl", "--output", "/tmp/x.csv"],
    ["nlp", "--input", "/nao/existe.jsonl", "--output", "/tmp/x.csv"],
    ["dw", "--input", "/nao/existe.csv", "--output", "/tmp/x.csv"],
])
def test_erros_retorna_codigo_diferente_de_zero(args):
    res = run_stage(args[0], args[2], args[4])
    assert res.returncode != 0


def test_dw_empate_e_menos_de_5(tmp_path):
    inp = tmp_path / "revenue_by_category.csv"
    inp.write_text("category,revenue\nb,10.00\na,10.00\nc,5.50\n", encoding="utf-8")
    out = tmp_path / "top.csv"
    assert run_stage("dw", inp, out).returncode == 0
    assert _lines(out) == ["category,revenue,rank", "a,10.00,1", "b,10.00,2", "c,5.50,3"]
