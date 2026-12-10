# Decisões técnicas

> Template. Apague as instruções em itálico e preencha tudo com as **suas**
> escolhas. Cada estágio e cada parte da nuvem precisa de uma entrada.
> Argumentos genéricos ("é a mais usada", "é mais fácil") não pontuam.
> Use fatos dos dados da MercadoFacil: tamanho, formato, cardinalidade,
> distribuição, custo, tempo medido.

Registro aqui as decisões que tomei. Cada entrada segue: **Problema · O que escolhi · Alternativas · Por que · Limitações ·
O que eu mudaria**. Os números que cito vêm da amostra (seed 42: 60 eventos, 10
produtos, 15 reviews, 10 títulos) e do dataset em escala (5.000.000 eventos,
250.000 produtos, 1.250.000 reviews), que medi com os scripts deste repositório.

---

## Ambiente de execução (Dockerfile)

- **Problema:** a correção constrói a imagem a partir do meu `Dockerfile` e roda
  `./run.sh` **sem rede**; precisa de Python 3.10, JDK 17 e as versões fixadas.
- **O que escolhi:** `python:3.10-slim-bookworm` + `openjdk-17-jdk-headless` (apt) +
  `procps` + `pip install -r requirements.txt`. `JAVA_HOME` aponta para um
  link simbólico independente de arquitetura (`/usr/lib/jvm/java-17-openjdk`),
  que funciona em amd64 e arm64. O `run.sh` exporta `SPARK_LOCAL_IP=127.0.0.1`,
  `SPARK_LOCAL_HOSTNAME=localhost` e, se o hostname do container não resolver
  (caso do `--network none`), o mapeia para 127.0.0.1 em `/etc/hosts`.
- **Alternativas que considerei:** `eclipse-temurin:17` + instalar Python 3.10 (Python
  compilado/terceiros, mais camadas); `bitnami/spark` (Spark/Python em versões
  que não batem com o `requirements.txt`); `python:3.10-slim` sem fixar a
  versão do Debian.
- **Por que escolhi:** a imagem oficial do Python garante exatamente 3.10; o
  **bookworm** é fixado porque o Debian trixie (novo padrão do `-slim`) não tem
  mais `openjdk-17` no repositório — a imagem deixaria de construir. O PySpark
  3.5.1 do pip já traz os JARs do Spark, então não é preciso baixar Spark à parte.
  Sem a correção do hostname, cada estágio Spark perdia ~8 s em tentativas de
  DNS no container sem rede (medido).
- **Limitações:** a imagem tem ~1,3 GB (JDK + PySpark). Escrever em
  `/etc/hosts` só funciona como root (o padrão do container); se não puder, o
  Spark apenas demora mais.
- **O que eu mudaria:** com limite de tamanho de imagem, usaria build multi-stage
  e `jre` em vez de `jdk`.

---

## wordcount

- **Problema:** contar palavras de `titles.txt` (10 linhas na amostra, 250 mil em escala) com o paradigma do Hadoop.
- **O que escolhi:** MapReduce implementado em Python com as fases **explícitas**:
  `input_splits` → `mapper` (emite `(palavra, 1)`) → `combiner` → `partitioner`
  (crc32 % R) → `shuffle_sort` → `reducer` → saída ordenada. Mappers e reducers
  rodam num `ProcessPoolExecutor` (4 mappers, 2 reducers), papel dos
  containers YARN.
- **Alternativas que considerei:** Hadoop Streaming (`hadoop jar hadoop-streaming.jar -mapper ... -reducer ...`);
  `mrjob` em modo local; `rdd.flatMap().reduceByKey()` no Spark.
- **Por que escolhi:** Hadoop não está na imagem pedida (só Python + JDK + libs) e o
  container não tem rede para baixá-lo; `mrjob` não está no `requirements.txt`.
  O Spark esconderia justamente as fases que o tema pede para mostrar. Com 250 mil
  títulos de 3 palavras do vocabulário fechado (5 adjetivos × 8 substantivos × 5
  marcas = 18 palavras distintas), o **combiner** reduz o que vai ao shuffle de
  750 mil pares para no máximo 18 × 4 mappers = 72 pares — exatamente o ganho que
  ele traz no Hadoop. O hash estável (crc32) evita que o `hash()` aleatorizado
  do Python mande a mesma chave para reducers diferentes em processos diferentes.
- **Limitações:** tudo roda numa máquina; não há HDFS, tolerância a falhas nem
  localidade de dados. O shuffle passa pela memória do driver.
- **O que eu mudaria:** com um cluster disponível, o mesmo `mapper`/`reducer`
  viraria um job de Hadoop Streaming sem mudar a lógica.

## stream

- **Problema:** contar eventos por `event_type` consumindo `events.jsonl` como **fluxo**.
- **O que escolhi:** **Spark Structured Streaming**. Um "produtor" fatia o arquivo em
  pedaços (20 linhas na amostra; em arquivos grandes, tamanho ajustado para no
  máximo 8 micro-lotes) num diretório monitorado; `readStream.json` com schema
  fixo e `maxFilesPerTrigger=1` consome um pedaço por micro-lote;
  `groupBy("event_type").count()` com `outputMode("complete")` e checkpoint mantém
  o estado entre lotes; `trigger(availableNow=True)` processa tudo que existe e
  encerra. O resultado acumulado vem do sink `memory`.
- **Alternativas que considerei:** Kafka + Spark (`format("kafka")`); gerador Python lendo linha
  a linha com um `Counter` (stream "na mão"); `trigger(once=True)`.
- **Por que escolhi:** não há broker Kafka no container (sem rede, sem serviço extra) e
  subir um seria desproporcional para 60 eventos; o diretório monitorado é a
  fonte de arquivos nativa do Structured Streaming e mantém **o mesmo plano de
  consulta** que eu usaria com Kafka (só muda o `format`). Fatiar em pedaços
  força 3 micro-lotes na amostra, então o estado acumulado é realmente exercido
  (com um único arquivo haveria um só lote — indistinguível de batch).
  `availableNow` (Spark ≥ 3.3) respeita `maxFilesPerTrigger`; `once` ignoraria
  e leria tudo de uma vez.
- **Limitações:** pedaços fixos de 20 linhas não escalam: com 1 M de eventos
  seriam 50 mil micro-lotes de custo fixo cada (medi: o estágio não terminou em
  6 min), por isso o pedaço cresce com o arquivo. A fatia é gravada em disco antes do consumo (não é ingestão
  real-time); modo `complete` guarda o estado inteiro — trivial aqui (3 chaves),
  mas não escalaria para chaves de alta cardinalidade.
- **O que eu mudaria:** em produção, Kafka como fonte, `outputMode("update")` e
  watermark se houvesse janelas de tempo.

## NoSQL

- **Problema:** contar produtos por categoria com um modelo NoSQL e garantir round-trip do catálogo.
- **O que escolhi:** modelo **de documentos** (estilo MongoDB): `DocumentCollection`
  com `_id = product_id`, `insert_many` com upsert, `find`, `count_documents` e
  `aggregate` com `$match`/`$group`/`$sort`. A contagem é o pipeline
  `[{"$group": {"_id": "$category", "quantidade": {"$sum": 1}}}, {"$sort": {"_id": 1}}]`.
  `parse`/`print_catalog` normalizam tipos e ordem de campos; propriedade
  testada com **Hypothesis** (150 catálogos aleatórios).
- **Alternativas que considerei:** chave-valor (Redis: `HINCRBY categoria`); colunar
  (Cassandra com tabela `produtos_por_categoria`); MongoDB real com `pymongo`.
- **Por que escolhi:** o produto é um agregado autocontido de 5 campos, lido inteiro e
  sem joins — o caso típico de documento. Chave-valor exigiria manter o
  contador à parte (desnormalização na escrita) e perderia consultas por outros
  campos; colunar exige modelar por consulta antes de saber as consultas. MongoDB
  real não está na imagem e o container não tem rede: a coleção em memória
  implementa a mesma semântica de `$group`, então o código migra para `pymongo`
  trocando a classe.
- **Limitações:** sem persistência, índices secundários ou sharding; `aggregate`
  suporta só os operadores usados.
- **O que eu mudaria:** com 250 mil produtos e consultas por marca/preço, usaria
  MongoDB/DocumentDB com índice em `category`.

## RDD

- **Problema:** receita por usuário (só `purchase`), ordenada numericamente.
- **O que escolhi:** `sc.textFile → filter(linha não vazia) → map(json.loads) →
  filter(purchase) → map((user_id:int, price:float)) → reduceByKey(add) →
  sortByKey → collect`. Formatação `f"{x:.2f}"` no driver.
- **Alternativas que considerei:** `groupByKey().mapValues(sum)`; `aggregateByKey`; DataFrame (proibido no estágio).
- **Por que escolhi:** `reduceByKey` combina localmente em cada partição antes do
  shuffle (como o combiner do MapReduce); `groupByKey` mandaria todos os preços
  pela rede. Em escala são ~500 mil compras para só 50 usuários
  (`user_id` ∈ [1000, 1049]) — o combine reduz o shuffle a ≤ 50 pares por
  partição. `user_id` é convertido para `int` **antes** do `sortByKey`, garantindo
  ordenação numérica.
- **Limitações:** `json.loads` em Python é lento comparado ao leitor JSON do
  Catalyst; `collect` supõe resultado pequeno (50 linhas aqui).
- **O que eu mudaria:** com milhões de usuários, gravaria com `saveAsTextFile` +
  merge em vez de `collect`.

## SQL

- **Problema:** receita por categoria juntando `events.parquet` e `products.parquet`.
- **O que escolhi:** DataFrames lidos de Parquet, registrados como views temporárias
  e a agregação inteira em **SQL** (`JOIN ... WHERE event_type='purchase'
  GROUP BY category ORDER BY category`).
- **Alternativas que considerei:** API de DataFrame (`join().groupBy().agg()`); pandas `merge`.
- **Por que escolhi:** o enunciado pede SQL; Parquet traz schema tipado (sem
  inferência) e permite *column pruning* — a consulta lê só 5 das 11 colunas. O
  Catalyst escolhe *broadcast hash join* porque `products` (250 mil linhas,
  poucos MB) cabe abaixo do limite de 10 MB de broadcast, evitando shuffle dos 5
  milhões de eventos.
- **Limitações:** eventos de produto inexistente somem no *inner join* (regra do
  enunciado); `SUM(double)` acumula erro de ponto flutuante — irrelevante com 2
  casas e valores até ~10⁸.
- **O que eu mudaria:** para valores financeiros reais, `DECIMAL(18,2)` desde a leitura.

## ML

- **Problema:** prever `converteu` com a configuração fixa (árvore, split 70/30, seed 42).
- **O que escolhi:** pandas lê `features.parquet`; scikit-learn conforme o enunciado;
  `accuracy_score` arredondado com `round(x, 4)`.
- **Alternativas que considerei:** Spark MLlib (`DecisionTreeClassifier` do `pyspark.ml`).
- **Por que escolhi:** o enunciado fixa `sklearn.train_test_split` e
  `sklearn.tree.DecisionTreeClassifier`; o MLlib usaria outro algoritmo de
  divisão e outra amostragem, e a acurácia não seria reproduzível. `event_type_idx`
  fica de fora por ser vazamento do rótulo (ver `analise.md`).
- **Limitações:** acurácia é enganosa com classes desbalanceadas (~10% de
  compras); árvore sem poda decora o treino.
- **O que eu mudaria:** reportaria F1/AUC e compararia com a linha de base de classe
  majoritária (feito em `analise.md`).

## NLP

- **Problema:** tokens e sentimento por léxico de 15 reviews (1,25 milhão em escala).
- **O que escolhi:** `str.split()` + contagem em `frozenset`s de positivos/negativos; empate → `neu`.
- **Alternativas que considerei:** Spark NLP / `pyspark.ml.feature.Tokenizer`; NLTK/spaCy.
- **Por que escolhi:** a regra é fixa e por token exato; `Tokenizer` do Spark converte
  para minúsculas (mudaria a regra) e NLTK/spaCy não estão na imagem. Busca em
  `frozenset` é O(1) por token.
- **Limitações:** sem negação ("nao recomendo" = 1 neg + 1 pos = `neu`), sem
  acentos/stemming. Detalhes em `analise.md`.
- **O que eu mudaria:** em escala, a mesma função como UDF vetorizada no Spark.

## DW

- **Problema:** top 5 categorias por receita com desempate por nome.
- **O que escolhi:** carregar o CSV numa tabela fato agregada (`fato_receita_categoria`)
  em **SQLite** em memória e ranquear com `ROW_NUMBER() OVER (ORDER BY
  revenue_cents DESC, category ASC)`. Receita guardada em **centavos inteiros**.
- **Alternativas que considerei:** `sorted()` em Python; `RANK()` em vez de `ROW_NUMBER()`; Spark SQL.
- **Por que escolhi:** ranking é consulta típica de DW e a função de janela expressa a
  regra declarativamente. `ROW_NUMBER` porque o contrato quer posições 1..5 sem
  repetição (desempate por categoria); `RANK` daria posições repetidas. Centavos
  inteiros tornam o empate exato (`10.10` vs `10.1` em float poderiam diferir).
  SQLite vem com o Python; Spark custaria ~20 s de JVM para ordenar 5 linhas.
- **Limitações:** SQLite não escala para fatos grandes (mono-processo).
- **O que eu mudaria:** no lake, a mesma consulta roda no Athena sobre a gold.

## Visualização

- **Problema:** dataset do dashboard com `pct_share` e gráficos que respondam perguntas de negócio.
- **O que escolhi:** estágio em Python puro (`pct_share = revenue / soma × 100`);
  gráficos com matplotlib em `docs/img/` (script `scripts/gerar_graficos.py`).
- **Alternativas que considerei:** pandas para o cálculo; Plotly/Power BI para gráficos.
- **Por que escolhi:** a entrada tem no máximo 5 linhas; pandas não acrescenta nada.
  PNG estático versionável é o formato pedido; Plotly gera HTML interativo que
  não aparece no GitHub.
- **Limitações:** a soma dos `pct_share` arredondados pode dar 99,99 ou 100,01.
- **O que eu mudaria:** com usuários de negócio, um dashboard no QuickSight sobre a gold.

## Pipeline integrado

- **Problema:** rodar todos os estágios a partir do diretório bruto e resumir.
- **O que escolhi:** funções `run()` de cada estágio chamadas em sequência, no mesmo
  processo, gravando intermediários num diretório temporário com os nomes do
  contrato; uma única `SparkSession` compartilhada. `MF_PIPELINE_KEEP` copia os
  intermediários (alimenta a API).
- **Alternativas que considerei:** chamar `./run.sh` para cada estágio (subprocessos); orquestrador (Airflow).
- **Por que escolhi:** cada subprocesso Spark sobe uma JVM nova — medido no container:
  ~15–20 s por subida; reaproveitar a sessão corta ~40 s do pipeline. Gravar os
  intermediários em arquivo (em vez de passar objetos) garante que o pipeline
  usa **exatamente** o mesmo caminho dos estágios isolados (ex.: o `dw` lê o CSV
  com 2 casas, como na correção).
- **Limitações:** um erro em qualquer estágio aborta o pipeline (fail-fast, intencional).
- **O que eu mudaria:** com agendamento diário e dependências externas, Airflow/Step Functions.

## API

- **Problema:** serviço HTTP real, concorrente, somente leitura, pronto em < 30 s, sem rede.
- **O que escolhi:** `http.server.ThreadingHTTPServer` da biblioteca padrão, uma
  thread por conexão, dados carregados na inicialização em estruturas imutáveis.
- **Alternativas que considerei:** FastAPI + Uvicorn; Flask.
- **Por que escolhi:** FastAPI/Flask **não estão no `requirements.txt`** e o container da
  correção não tem rede para instalá-los. O volume (4 arquivos, < 2 KB) e a
  carga (consultas em memória, microssegundos) não pedem I/O assíncrono. Sobe
  em < 1 s.
- **Limitações:** threads competem pelo GIL (irrelevante para respostas em
  memória); sem HTTPS, autenticação ou validação de schema automática.
- **O que eu mudaria:** exposição pública → FastAPI atrás de um proxy com TLS e auth.

---

## Nuvem (AWS)

### Alternativa ao `aws_s3_bucket` bloqueado
- **Problema:** criar bucket privado via Terraform, esvaziado e removido no `destroy`, sem `aws_s3_bucket`.
- **O que escolhi:** `terraform_data` (núcleo do Terraform) com `local-exec`:
  `create-bucket`, `put-public-access-block`, `put-bucket-encryption`; e
  provisioner `when = destroy` com `aws s3 rb --force` (esvazia e remove).
- **Alternativas que considerei:** `aws_cloudformation_stack` com `AWS::S3::Bucket`; usar
  bucket criado manualmente via `data "aws_s3_bucket"`.
- **Por que escolhi:** o `aws_s3_bucket` do provider 5.x lê ~15 configurações do bucket
  (accelerate, object lock, replication...) e a SCP nega algumas; a CLI chama
  só as 3 APIs necessárias. CloudFormation não remove bucket com objetos (o
  `destroy` falharia depois do job gravar a silver). Bucket manual quebra a
  exigência de recriar tudo por comando.
- **Limitações:** depende da AWS CLI e de `bash` na máquina que roda o
  Terraform; não há *drift detection* do bucket.
- **O que eu mudaria:** numa conta sem SCP, `aws_s3_bucket` + `force_destroy = true`.

### Camadas raw / silver / gold
- **Problema:** separar dado bruto, dado confiável e dado de negócio.
- **O que escolhi:** `raw/<base>/` = arquivos exatamente como gerados (auditoria e
  reprocessamento); `silver/` = Parquet tipado, validado e deduplicado;
  `quarentena/` = rejeitados com motivo; `gold/` = agregados de negócio.
- **Alternativas que considerei:** duas camadas (raw → gold direto); Delta/Iceberg.
- **Por que escolhi:** sem silver, cada tabela gold repetiria a validação; com ela, uma
  regra corrigida reprocessa a partir da raw sem novo upload. Iceberg exigiria
  configuração extra no Glue 4.0 e no Athena, sem ganho para cargas completas
  (overwrite) como esta.
- **Limitações:** dados triplicados no S3 (raw JSON + silver + gold), embora a
  silver em Parquet/Snappy seja ~5x menor que o JSON.
- **O que eu mudaria:** com cargas incrementais e *upserts*, Iceberg.

### Regras da silver e rejeitados
- **Problema:** garantir tipos, nulos, domínio, preço e unicidade de `event_id`.
- **O que escolhi:** leitura com todos os campos como texto, motivo único por registro
  (primeira regra que falha), deduplicação por `ROW_NUMBER` mantendo o menor
  `ts`, quarentena em JSON com o registro original. Detalhes em `aws-lab/REGRAS_SILVER.md`.
- **Alternativas que considerei:** `mode=DROPMALFORMED` (descarta em silêncio); AWS Glue Data Quality (DQDL).
- **Por que escolhi:** descartar em silêncio impede auditoria; DQDL avalia regras mas
  não separa os registros com motivo do jeito que a quarentena pede e não roda
  localmente.
- **Limitações:** só o primeiro motivo é registrado.
- **O que eu mudaria:** com muitas regras, gravaria a lista completa de motivos (array).

### Tabelas gold
- **O que escolhi:** `receita_por_categoria` (mesma regra do `sql`),
  `funil_por_categoria` (views, carrinhos, compras, taxa de conversão),
  `receita_diaria` (receita, pedidos e compradores por dia) e
  `sentimento_por_produto` (rating médio, n. de reviews).
- **Alternativas que considerei:** receita por usuário (só 50 usuários — pouco útil como tabela).
- **Por que escolhi:** respondem às perguntas do planejamento (categoria líder, funil,
  sazonalidade, satisfação) e são pequenas (5 a ~3,5 mil linhas), então o Athena
  as lê em milissegundos.

### Tipo e número de workers
- **O que escolhi:** 2 × `G.1X` (1 DPU cada: 4 vCPU, 16 GB).
- **Alternativas que considerei:** `G.2X`; 10 workers (padrão do console); Python Shell job.
- **Por que escolhi:** o dataset em escala tem 654 MB de JSON de eventos (838 MB com reviews e produtos); 2 workers dão
  8 vCPU e 32 GB, sobra de memória para o shuffle da deduplicação. Glue cobra
  por DPU-hora com mínimo de 1 min: dobrar workers não reduz o tempo pela metade
  porque boa parte é partida do cluster (~1 min) e escrita. O Learner Lab também
  limita a concorrência de DPUs. Conta completa em `aws-lab/nuvem.md`.
- **Limitações:** para 1 TB, 2 workers levariam horas (ver extrapolação em `nuvem.md`).
- **O que eu mudaria:** para 1 TB, G.2X com *auto scaling* (até ~20 workers).

### Organização física comparada no Athena
- **O que escolhi:** mesma tabela de eventos em (A) **JSON Lines sem partição**
  (`raw/events/`) e (B) **Parquet Snappy particionado por mês** (`silver/events/`),
  consulta filtrando janeiro/2024.
- **Alternativas que considerei:** Parquet sem partição vs. particionado (isola só o efeito da partição).
- **Por que escolhi:** é a decisão real do projeto (raw vs. silver) e mostra os dois
  efeitos somados: poda de partição (lê 1 dos meses — 23 na execução medida com 1 M eventos; ~114 com 5 M) e formato colunar (lê 3
  de 9 colunas, comprimidas). Mês e não dia: 5 M eventos a 1/min cobrem ~3.472
  dias; partição diária daria ~1.440 linhas (~30 KB) por arquivo — arquivos
  pequenos demais para o Athena.
- **Limitações:** consultas sem filtro de data não se beneficiam da partição.
- **Resultado que medi (1 M eventos, 23 partições):** (A) 130.053.535 bytes em
  1.446 ms; (B) 225.955 bytes em 817 ms — ~575× menos dados, mesmo resultado.
  Tabela completa em `aws-lab/nuvem.md` §3.

### Encerramento do script no Glue (`sys.exit`)
- **Problema que encontrei na nuvem:** a 1ª execução do job terminou `FAILED` com
  `SystemExit: 0`, embora a lógica tivesse rodado: o Glue 4.0 trata qualquer
  `SystemExit` (inclusive código 0) como falha. Localmente o `sys.exit(0)` era
  inofensivo, por isso os testes não pegaram.
- **O que escolhi:** o `__main__` só chama `sys.exit(rc)` quando `rc != 0`; o
  `job.commit()` passa a ser a última ação. A 2ª execução terminou `SUCCEEDED`
  em 123 s (2 × G.1X, 246 DPU-segundos) sobre 184 MiB de raw.
- **O que aprendi:** "roda localmente" não garante "roda no serviço gerenciado"; a
  evidência 4 mostra as duas execuções.
