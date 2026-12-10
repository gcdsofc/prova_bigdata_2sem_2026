# API de consulta (local)

Serviço HTTP **somente leitura** sobre as saídas do pipeline. Código em
[`src/mercadofacil/api.py`](../src/mercadofacil/api.py); testes em
[`tests/test_api.py`](../tests/test_api.py).

## Como subir

A entrada é um diretório com os quatro arquivos gerados pelos estágios
anteriores: `revenue_by_category.csv`, `top_categories.csv`,
`dashboard_dataset.csv` e `pipeline_summary.json`.

```bash
# 1. gerar os artefatos (o pipeline grava os intermediários se MF_PIPELINE_KEEP estiver definido)
MF_PIPELINE_KEEP=/tmp/artefatos ./run.sh pipeline --input data/amostra --output /tmp/artefatos/pipeline_summary.json

# 2. subir a API (porta padrão 8000, escuta em 0.0.0.0, em primeiro plano até Ctrl+C)
./run.sh api --input /tmp/artefatos --port 8000
```

No container:

```bash
docker build -t prova-bigdata .
docker run --rm -p 8000:8000 prova-bigdata bash -c \
  'MF_PIPELINE_KEEP=/tmp/a ./run.sh pipeline --input data/amostra --output /tmp/a/pipeline_summary.json \
   && ./run.sh api --input /tmp/a'
```

- Os arquivos são lidos **uma única vez** na inicialização; a API não escreve nada.
- Fica pronta em menos de 1 s (não usa Spark), bem abaixo do limite de 30 s.
- Se o diretório ou algum dos quatro arquivos não existir, o processo termina
  com código `1` e mensagem em `stderr`.

## Contrato

Todas as respostas são `application/json; charset=utf-8`, UTF-8, com **chaves
ordenadas**. Valores monetários e percentuais são **texto com 2 casas**;
`rank` é inteiro.

| Método e caminho | Status | Corpo |
|---|---|---|
| `GET /health` | 200 | `{"status": "ok"}` |
| `GET /receita-por-categoria` | 200 | lista de `{"category", "revenue"}` ordenada por `category` |
| `GET /receita-por-categoria/{categoria}` | 200 / 404 | `{"category", "revenue"}` ou `{"erro": "..."}` |
| `GET /top-categorias` | 200 | lista de `{"category", "pct_share", "rank", "revenue"}` ordenada por `rank` |
| `GET /resumo` | 200 | conteúdo de `pipeline_summary.json` |

### Erros

| Situação | Status | Corpo |
|---|---|---|
| Caminho inexistente (qualquer método) | 404 | `{"erro": "caminho nao encontrado: /x"}` |
| Categoria inexistente | 404 | `{"erro": "categoria nao encontrada: x"}` |
| Método diferente de `GET` em caminho existente (`POST`, `PUT`, `PATCH`, `DELETE`, `HEAD`, `OPTIONS`) | 405 | `{"erro": "metodo POST nao permitido; use GET"}` + cabeçalho `Allow: GET` |
| Falha inesperada no handler | 500 | `{"erro": "erro interno: ..."}` (o servidor continua de pé) |

A categoria no caminho é decodificada de URL (`/receita-por-categoria/cama%20mesa`
procura `cama mesa`). Uma barra final é ignorada (`/health/` = `/health`).

## Exemplos (amostra, seed 42)

```bash
$ curl -s localhost:8000/health
{"status": "ok"}

$ curl -s localhost:8000/receita-por-categoria
[{"category": "eletronicos", "revenue": "679.58"}, {"category": "livros", "revenue": "885.52"}, {"category": "moda", "revenue": "251.16"}]

$ curl -s localhost:8000/receita-por-categoria/livros
{"category": "livros", "revenue": "885.52"}

$ curl -s -i localhost:8000/receita-por-categoria/brinquedos
HTTP/1.1 404 Not Found
Content-Type: application/json; charset=utf-8
{"erro": "categoria nao encontrada: brinquedos"}

$ curl -s localhost:8000/top-categorias
[{"category": "livros", "pct_share": "48.76", "rank": 1, "revenue": "885.52"},
 {"category": "eletronicos", "pct_share": "37.42", "rank": 2, "revenue": "679.58"},
 {"category": "moda", "pct_share": "13.83", "rank": 3, "revenue": "251.16"}]

$ curl -s localhost:8000/resumo
{"categorias_ranqueadas": ["livros", "eletronicos", "moda"], "event_counts": {"add_to_cart": 14, "purchase": 6, "view": 40}, "ml_accuracy": 0.9444, ...}

$ curl -s -i -X POST localhost:8000/health
HTTP/1.1 405 Method Not Allowed
Allow: GET
{"erro": "metodo POST nao permitido; use GET"}

$ curl -s -i localhost:8000/nao-existe
HTTP/1.1 404 Not Found
{"erro": "caminho nao encontrado: /nao-existe"}
```

Com Python (cliente):

```python
import json, urllib.request
with urllib.request.urlopen("http://localhost:8000/top-categorias") as r:
    top = json.load(r)
print(top[0]["category"], top[0]["pct_share"])   # livros 48.76
```

## Concorrência

O servidor é um `ThreadingHTTPServer`: cada conexão é atendida por uma thread.
Os dados ficam em estruturas imutáveis (`tuple`, `MappingProxyType`) carregadas
antes de aceitar conexões, então as threads só leem e não precisam de lock. O
teste `test_requisicoes_concorrentes` dispara 100 requisições com 20 clientes
simultâneos e exige 100% de respostas 200; `test_processo_real_run_sh` sobe a
API via `./run.sh` em processo próprio e espera o `/health` em até 30 s.
