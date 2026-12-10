"""Teste local do job Glue (raw -> silver/quarentena -> gold), sem AWS."""
import glob
import json
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
VOLUME = 3000


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    base = tmp_path_factory.mktemp("etl")
    raw, lake = base / "raw", base / "lake"
    subprocess.run([sys.executable, str(ROOT / "gerar_dados.py"), "--modo", "escala", "--seed", "42",
                    "--volume", str(VOLUME), "--saida", str(raw),
                    "--formatos", "events.jsonl", "products.json", "reviews.jsonl"], check=True)
    clean_events = pd.read_json(raw / "events.jsonl", lines=True)
    clean_products = pd.read_json(raw / "products.json")
    subprocess.run([sys.executable, str(ROOT / "aws-lab/scripts/injetar_sujeira.py"), str(raw)], check=True)
    res = subprocess.run([sys.executable, str(ROOT / "aws-lab/job/etl_job.py"),
                          "--raw_path", str(raw), "--lake_path", str(lake)],
                         capture_output=True, text=True, timeout=900)
    assert res.returncode == 0, res.stderr[-3000:]
    return lake, clean_events, clean_products


def _quarentena(lake, tabela):
    return [json.loads(l) for f in glob.glob(str(lake / "quarentena" / tabela / "*.json"))
            for l in open(f, encoding="utf-8")]


def test_quarentena_tem_cada_motivo(lake):
    lk, _, _ = lake
    motivos = {r["motivo"] for r in _quarentena(lk, "events")}
    assert motivos == {"E1_json_malformado", "E2_event_id_nulo", "E3_user_id_tipo_invalido",
                       "E4_event_type_fora_do_dominio", "E5_preco_nao_positivo",
                       "E6_event_id_duplicado"}
    assert {r["motivo"] for r in _quarentena(lk, "products")} == {"P3_preco_nao_positivo",
                                                                  "P4_product_id_duplicado"}
    assert {r["motivo"] for r in _quarentena(lk, "reviews")} == {"R3_rating_fora_de_1_a_5"}


def test_silver_sem_duplicatas_e_conservacao(lake):
    lk, clean, _ = lake
    s = pd.read_parquet(lk / "silver" / "events")
    assert s["event_id"].is_unique
    assert len(s) == len(clean)  # todos os limpos sobrevivem; so os sujos saem
    assert len(s) + len(_quarentena(lk, "events")) == len(clean) + 7
    assert set(s["event_type"]) <= {"view", "add_to_cart", "purchase"}
    assert (s["price"] > 0).all()


def test_gold_receita_por_categoria_igual_ao_estagio_sql(lake):
    lk, ev, pr = lake
    m = ev[ev.event_type == "purchase"].merge(pr[["product_id", "category"]], on="product_id")
    exp = m.groupby("category")["price"].sum().round(2)
    g = pd.read_parquet(lk / "gold" / "receita_por_categoria").set_index("category").sort_index()
    assert list(g.index) == list(exp.index)
    for cat, val in exp.items():
        assert f"{float(g.loc[cat, 'revenue']):.2f}" == f"{val:.2f}"


def test_gold_tem_ao_menos_duas_tabelas(lake):
    lk, _, _ = lake
    tabelas = [p.name for p in (lk / "gold").iterdir() if p.is_dir()]
    assert len(tabelas) >= 2
    funil = pd.read_parquet(lk / "gold" / "funil_por_categoria")
    assert {"views", "carrinhos", "compras", "taxa_conversao_pct"} <= set(funil.columns)
