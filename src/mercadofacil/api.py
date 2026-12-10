"""API HTTP de consulta (somente leitura) sobre as saidas do pipeline.

Servidor ``ThreadingHTTPServer`` da biblioteca padrao: cada requisicao e
atendida numa thread propria, em processo proprio (``./run.sh api``). Os
arquivos sao lidos **uma vez** na inicializacao e mantidos em memoria como
estruturas imutaveis, entao as threads apenas leem (sem locks).
"""
from __future__ import annotations

import json
import sys
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import MappingProxyType
from urllib.parse import unquote, urlsplit

from .common import StageError, read_csv, require_dir

REQUIRED_FILES = (
    "revenue_by_category.csv",
    "top_categories.csv",
    "dashboard_dataset.csv",
    "pipeline_summary.json",
)


class DataStore:
    """Carrega os artefatos na inicializacao; depois disso so ha leitura."""

    def __init__(self, input_dir: str | Path):
        d = require_dir(input_dir)
        for name in REQUIRED_FILES:
            if not (d / name).is_file():
                raise StageError(f"arquivo obrigatorio ausente na entrada da api: {d / name}")

        revenue = [
            {"category": r["category"], "revenue": f"{float(r['revenue']):.2f}"}
            for r in read_csv(d / "revenue_by_category.csv")
        ]
        revenue.sort(key=lambda r: r["category"])
        self.revenue: tuple = tuple(revenue)
        self.revenue_index = MappingProxyType({r["category"]: r for r in revenue})

        top = [
            {
                "category": r["category"],
                "revenue": f"{float(r['revenue']):.2f}",
                "rank": int(r["rank"]),
                "pct_share": f"{float(r['pct_share']):.2f}",
            }
            for r in read_csv(d / "dashboard_dataset.csv")
        ]
        top.sort(key=lambda r: r["rank"])
        self.top: tuple = tuple(top)
        self.summary = json.loads((d / "pipeline_summary.json").read_text(encoding="utf-8"))


def _json_bytes(obj) -> bytes:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True).encode("utf-8")


def make_handler(store: DataStore):
    class Handler(BaseHTTPRequestHandler):
        server_version = "MercadoFacilAPI/1.0"
        protocol_version = "HTTP/1.1"

        # ---------------- infraestrutura ----------------
        def log_message(self, fmt, *args):  # log enxuto em stderr
            sys.stderr.write("[api] %s - %s\n" % (self.address_string(), fmt % args))

        def _send(self, status: int, payload, extra_headers: dict | None = None) -> None:
            body = _json_bytes(payload)
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            for k, v in (extra_headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _route(self):
            """Devolve (handler, None) ou (None, None) se o caminho nao existe."""
            path = urlsplit(self.path).path
            if len(path) > 1 and path.endswith("/"):
                path = path.rstrip("/")
            if path == "/health":
                return lambda: (200, {"status": "ok"})
            if path == "/receita-por-categoria":
                return lambda: (200, list(store.revenue))
            prefix = "/receita-por-categoria/"
            if path.startswith(prefix) and len(path) > len(prefix):
                cat = unquote(path[len(prefix):])
                if "/" in cat:
                    return None

                def one():
                    item = store.revenue_index.get(cat)
                    if item is None:
                        return 404, {"erro": f"categoria nao encontrada: {cat}"}
                    return 200, dict(item)

                return one
            if path == "/top-categorias":
                return lambda: (200, list(store.top))
            if path == "/resumo":
                return lambda: (200, store.summary)
            return None

        def _dispatch(self, method: str) -> None:
            try:
                handler = self._route()
                if handler is None:
                    self._send(404, {"erro": f"caminho nao encontrado: {urlsplit(self.path).path}"})
                    return
                if method != "GET":
                    self._send(
                        405,
                        {"erro": f"metodo {method} nao permitido; use GET"},
                        {"Allow": "GET"},
                    )
                    return
                status, payload = handler()
                self._send(status, payload)
            except Exception as exc:  # nunca derruba o servidor
                self._send(500, {"erro": f"erro interno: {exc}"})

        def do_GET(self):
            self._dispatch("GET")

        def do_POST(self):
            self._discard_body()
            self._dispatch("POST")

        def do_PUT(self):
            self._discard_body()
            self._dispatch("PUT")

        def do_PATCH(self):
            self._discard_body()
            self._dispatch("PATCH")

        def do_DELETE(self):
            self._dispatch("DELETE")

        def do_HEAD(self):
            self._dispatch("HEAD")

        def do_OPTIONS(self):
            self._dispatch("OPTIONS")

        def _discard_body(self):
            n = int(self.headers.get("Content-Length") or 0)
            if n > 0:
                self.rfile.read(n)

    return Handler


class APIServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128


def build_server(input_dir: str, host: str = "0.0.0.0", port: int = 8000) -> APIServer:
    store = DataStore(input_dir)
    return APIServer((host, port), make_handler(store))


def serve(input_dir: str, host: str = "0.0.0.0", port: int = 8000) -> None:
    server = build_server(input_dir, host, port)
    print(f"[api] escutando em http://{host}:{server.server_address[1]}", file=sys.stderr, flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
