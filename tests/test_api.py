"""Testes da API: contrato dos endpoints, erros 404/405, concorrencia e processo real."""
import json
import socket
import subprocess
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from mercadofacil.api import build_server

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def dados(tmp_path_factory):
    d = tmp_path_factory.mktemp("api")
    (d / "revenue_by_category.csv").write_text(
        "category,revenue\neletronicos,679.58\nlivros,885.52\nmoda,251.16\n", encoding="utf-8")
    (d / "top_categories.csv").write_text(
        "category,revenue,rank\nlivros,885.52,1\neletronicos,679.58,2\nmoda,251.16,3\n", encoding="utf-8")
    (d / "dashboard_dataset.csv").write_text(
        "category,revenue,rank,pct_share\nlivros,885.52,1,48.76\neletronicos,679.58,2,37.42\nmoda,251.16,3,13.83\n",
        encoding="utf-8")
    (d / "pipeline_summary.json").write_text(json.dumps({"top_category": "livros", "ml_accuracy": 0.9444}))
    return d


@pytest.fixture(scope="module")
def base_url(dados):
    srv = build_server(str(dados), host="127.0.0.1", port=0)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()


def call(url, method="GET", data=None):
    req = urllib.request.Request(url, method=method, data=data)
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, r.headers, r.read().decode("utf-8")
    except urllib.error.HTTPError as e:
        return e.code, e.headers, e.read().decode("utf-8")


def test_health(base_url):
    st, h, body = call(base_url + "/health")
    assert st == 200 and json.loads(body) == {"status": "ok"}
    assert h["Content-Type"].startswith("application/json")


def test_receita_por_categoria(base_url):
    st, _, body = call(base_url + "/receita-por-categoria")
    data = json.loads(body)
    assert st == 200
    assert [d["category"] for d in data] == ["eletronicos", "livros", "moda"]
    assert data[0] == {"category": "eletronicos", "revenue": "679.58"}
    assert body.index('"category"') < body.index('"revenue"')  # chaves ordenadas


def test_receita_uma_categoria(base_url):
    st, _, body = call(base_url + "/receita-por-categoria/livros")
    assert st == 200 and json.loads(body) == {"category": "livros", "revenue": "885.52"}
    st, _, body = call(base_url + "/receita-por-categoria/inexistente")
    assert st == 404 and "erro" in json.loads(body)


def test_top_categorias(base_url):
    st, _, body = call(base_url + "/top-categorias")
    data = json.loads(body)
    assert st == 200
    assert data[0] == {"category": "livros", "pct_share": "48.76", "rank": 1, "revenue": "885.52"}
    assert [d["rank"] for d in data] == [1, 2, 3]


def test_resumo(base_url, dados):
    st, _, body = call(base_url + "/resumo")
    assert st == 200
    assert json.loads(body) == json.loads((dados / "pipeline_summary.json").read_text())


def test_404_e_405(base_url):
    st, _, body = call(base_url + "/nao-existe")
    assert st == 404 and "erro" in json.loads(body)
    st, h, body = call(base_url + "/health", method="POST", data=b"{}")
    assert st == 405 and "erro" in json.loads(body) and h["Allow"] == "GET"
    st, _, _ = call(base_url + "/receita-por-categoria", method="DELETE")
    assert st == 405


def test_requisicoes_concorrentes(base_url):
    urls = [base_url + p for p in ("/health", "/resumo", "/top-categorias", "/receita-por-categoria")] * 25
    with ThreadPoolExecutor(max_workers=20) as pool:
        results = list(pool.map(call, urls))
    assert all(r[0] == 200 for r in results)


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_processo_real_run_sh(dados):
    port = _free_port()
    proc = subprocess.Popen(["bash", str(ROOT / "run.sh"), "api", "--input", str(dados), "--port", str(port)],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        deadline = time.time() + 30
        while time.time() < deadline:
            try:
                st, _, body = call(f"http://127.0.0.1:{port}/health")
                if st == 200:
                    break
            except OSError:
                time.sleep(0.2)
        else:
            pytest.fail("api nao ficou pronta em 30 s")
        assert json.loads(body) == {"status": "ok"}
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def test_api_entrada_invalida_falha():
    res = subprocess.run(["bash", str(ROOT / "run.sh"), "api", "--input", "/nao/existe"],
                         capture_output=True, timeout=30)
    assert res.returncode != 0
