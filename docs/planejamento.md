# Planejamento do projeto — Plataforma de dados da MercadoFacil

> Escrevi este documento **antes** da implementação. A seção final
> ("Revisão pós-implementação") registra o que mudou e por quê.

## 1. Problema de negócio

A MercadoFacil é um marketplace que gera um fluxo contínuo de eventos de
navegação (`view`), intenção (`add_to_cart`) e compra (`purchase`), além de
catálogo de produtos e avaliações textuais. Hoje esses dados ficam espalhados
em arquivos JSON/Parquet, sem um caminho padronizado até quem decide.
As áreas de negócio precisam responder, de forma reprodutível:

- Quanto cada **categoria** fatura e quais são as categorias líderes?
- Quanto cada **cliente** gasta (base para fidelidade e segmentação)?
- Como está o **funil** view → carrinho → compra?
- O que os clientes **dizem** dos produtos (sentimento das reviews)?
- É possível **prever a conversão** de um evento a partir de sinais de preço e perfil?

## 2. Objetivos (mensuráveis)

| # | Objetivo | Métrica de sucesso |
|---|---|---|
| O1 | Pipeline local reprodutível com os 11 estágios via `./run.sh` | 11/11 estágios com código de saída 0 no container, sem rede |
| O2 | Saídas idênticas ao contrato | 100% dos valores, ordenação e casas decimais conferidos por testes próprios (pytest) |
| O3 | Processar o dataset em escala (5 milhões de eventos) na AWS | Glue Job em `SUCCEEDED`; gold consultável no Athena |
| O4 | Qualidade de dados explícita | 100% dos registros rejeitados na silver com motivo em `quarentena/` |
| O5 | Custo controlado | Estimativa de ponta a ponta para 1 TB por base; `terraform destroy` ao fim de cada sessão |
| O6 | Servir os resultados | API HTTP local respondendo `/health` em < 30 s e atendendo requisições concorrentes |

## 3. Dados e fontes

| Fonte | Formato | Volume (amostra / escala) | Uso |
|---|---|---|---|
| `events` | JSONL e Parquet | 60 / 5.000.000 linhas | stream, rdd, sql, silver/gold |
| `products` | JSON (array) e Parquet | 10 / 250.000 linhas | nosql, sql (dimensão categoria) |
| `reviews` | JSONL | 15 / 1.250.000 linhas | nlp |
| `titles.txt` | texto | 10 / 250.000 linhas | wordcount |
| `features.parquet` | Parquet | 60 / 5.000.000 linhas | ml |

Todos são gerados por `gerar_dados.py` (seed 42), de forma determinística,
o que permite comparar amostra e escala com o mesmo código.

## 4. Ferramentas de Big Data (e por que cada uma)

| Ferramenta | Onde | Por quê |
|---|---|---|
| **MapReduce** (implementado em Python, fases map/shuffle/reduce explícitas) | `wordcount` | É o paradigma do tema Hadoop; o volume de títulos não justifica subir um cluster Hadoop no container. |
| **Spark Structured Streaming** | `stream` | Consome os eventos como fluxo em micro-lotes com estado acumulado, mesmo modelo que se usaria com Kafka como fonte. |
| **Modelo de documentos** (coleção + pipeline de agregação) | `nosql` | Produtos são documentos autocontidos e lidos por categoria; não há relacionamentos complexos. |
| **Spark RDD** | `rdd` | Pedido pelo tema; `reduceByKey` é a agregação natural chave-valor. |
| **Spark SQL / DataFrames** | `sql` | Join + agregação declarativos, com otimizador Catalyst. |
| **scikit-learn** | `ml` | Configuração exigida pelo enunciado. |
| **Léxico + tokenização por espaço** | `nlp` | Regra exigida; transparente e auditável. |
| **SQL com função de janela (SQLite)** | `dw` | Ranking é consulta analítica típica de DW. |
| **Python stdlib (`http.server` com threads)** | `api` | Sem dependências extras, funciona offline no container. |
| **Terraform + S3 + Glue + Athena** | nuvem | Infra como código, ETL Spark gerenciado e consulta serverless; tudo disponível no Learner Lab. |
| **Docker** | ambiente | Python 3.10 + JDK 17 fixos, igual à correção. |

## 5. Arquitetura

![Arquitetura](img/arquitetura.png)

Fonte editável do desenho: [`img/arquitetura.py`](img/arquitetura.py)
(diagrama como código, gera o PNG com matplotlib).

Decisões de desenho:

1. **Duas trilhas com a mesma lógica.** A trilha local (container) processa a
   amostra pelos 11 estágios; a trilha de nuvem processa o dataset em escala
   no Glue. O job do Glue é escrito em PySpark puro e também roda no
   container, então a mesma regra de silver/gold é testada sem AWS.
2. **Medalhão (raw → silver → gold).** `raw` guarda os arquivos exatamente como
   chegaram (auditoria e reprocessamento); `silver` é Parquet tipado e
   validado, com rejeitados em `quarentena/`; `gold` são tabelas de negócio
   prontas para consulta.
3. **Consumo desacoplado.** Athena consulta a gold pelo catálogo do Glue
   (alimentado pelo crawler); localmente, a API lê apenas os arquivos finais
   do pipeline e não escreve nada.
4. **Estágios encadeados por arquivo.** `sql → dw → viz` trocam CSVs, o que
   permite executar e testar cada estágio isoladamente, como faz a correção.

## 6. Riscos

| Risco | Prob. | Impacto | Mitigação |
|---|---|---|---|
| Sessão do Learner Lab expira (~4 h) no meio da execução | Alta | Médio | Rodar primeiro com `--volume` pequeno; scripts idempotentes; `terraform destroy` ao fim de cada sessão |
| SCP bloqueia recursos (ex.: `aws_s3_bucket`, IAM) | Alta | Alto | Bucket criado via AWS CLI em `terraform_data`; uso da `LabRole` por ARN |
| Diferenças de arredondamento entre Spark e Python | Média | Alto | Formatação única `f"{x:.2f}"` no driver; testes com valores calculados de forma independente |
| Container sem rede na correção | Certa | Alto | Spark em `local[*]`, sem downloads em tempo de execução; `driver.host=127.0.0.1` |
| Arquivos com CRLF vindos do Windows quebram `run.sh` | Média | Alto | `.gitattributes` com `eol=lf` e `sed` no Dockerfile |
| Dados pessoais (user_id, comportamento) expostos | Média | Alto | Gold agregada, bucket privado com criptografia, IAM mínimo (ver `fundamentos.md`) |
| Custo inesperado na AWS | Baixa (Lab) | Médio | 2 workers G.1X, timeout no job, destroy sempre |

## 7. Cronograma

| Etapa | Entregável | Duração estimada |
|---|---|---|
| 1 | Planejamento, desenho inicial da arquitetura | 0,5 dia |
| 2 | Dockerfile + `run.sh` + estágios batch (`wordcount`, `nosql`, `rdd`, `sql`) | 1 dia |
| 3 | `stream`, `ml`, `nlp`, `dw`, `viz`, `pipeline` | 1 dia |
| 4 | API + testes próprios (pytest) | 0,5 dia |
| 5 | Terraform + job Glue rodando localmente | 1 dia |
| 6 | Execução no Learner Lab (volume pequeno → completo), evidências, Athena | 1 sessão de ~4 h |
| 7 | Documentação (fundamentos, modelo dimensional, visualização, análise, nuvem, decisões) | 1 dia |
| 8 | Revisão do desenho e deste plano | 0,5 dia |

## 8. Revisão pós-implementação (o que mudou e por quê)

- **Spark compartilhado no pipeline.** Planejado: chamar cada estágio como
  processo separado. Implementado: o estágio `pipeline` chama as funções dos
  estágios no mesmo processo e reaproveita uma única `SparkSession`, porque
  subir a JVM três vezes custava ~3x o tempo total na amostra.
- **Saída única dos estágios Spark.** Em vez de `coalesce(1)` + renomear o
  `part-*`, os resultados agregados (no máximo dezenas de linhas, uma por
  usuário/categoria) são coletados no driver e gravados com a mesma função de
  formatação de todos os estágios. Isso garante 2 casas exatas e evita
  diretórios intermediários.
- **Streaming com múltiplos micro-lotes.** O arquivo de entrada é fatiado em
  pedaços no diretório monitorado e lido com `maxFilesPerTrigger=1`, para que o
  estado seja de fato acumulado entre micro-lotes (com um único arquivo, o
  "stream" teria um só lote e seria indistinguível de um batch).
  Em volume grande, pedaços fixos de 20 linhas viravam dezenas de milhares
  de micro-lotes (o estágio não terminou em 6 min com 1 M de eventos); o
  tamanho do pedaço passou a crescer com o arquivo (no máximo 8 micro-lotes).
- **Medições locais em 1/5 da escala.** Eu tinha planejado rodar tudo com 5 M de
  eventos localmente. O gerador mantém o dataset inteiro em memória e esgotou os
  3,9 GB do container; medi o `events.jsonl` de 5 M diretamente e o resto
  com 1 M (linear no volume). Na nuvem o volume completo é o padrão.
- **Silver particionada por mês, não por dia.** 5 M eventos a 1/min cobrem
  ~3.472 dias; partição diária geraria arquivos de ~30 KB.
- **Job Glue sem dependência de `awsglue`.** Para rodar igual no container e no
  Glue, o job usa só PySpark e registra o `Job` do Glue apenas se o módulo existir.
- **API incluída no desenho** como camada de consumo local, ao lado do Athena.
- **Bucket via `terraform_data`**: não estava previsto que o `aws_s3_bucket`
  seria bloqueado; a alternativa está justificada em `aws-lab/nuvem.md`.
