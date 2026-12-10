# Nuvem — AWS Academy Learner Lab (us-east-1)

Infra em [`infra/`](infra/), job em [`job/etl_job.py`](job/etl_job.py), regras
em [`REGRAS_SILVER.md`](REGRAS_SILVER.md), scripts em [`scripts/`](scripts/),
prints em [`evidencias/`](evidencias/).

## 0. Restrições do Learner Lab e como contornei

| Restrição | Contorno |
|---|---|
| `aws_s3_bucket` bloqueado por SCP | `terraform_data` + AWS CLI (`create-bucket`, `put-public-access-block`, `put-bucket-encryption`) e provisioner de destroy `aws s3 rb --force`. Ver justificativa abaixo. |
| Não é permitido criar roles/políticas IAM | Job e crawler usam a **LabRole** por ARN (`var.lab_role_arn`); nenhuma `aws_iam_*` no código. |
| Somente `us-east-1` | `var.region` com `validation` que recusa outra região. |
| Credenciais temporárias (~4 h) | Lidas do ambiente (`~/.aws/credentials` copiado de *AWS Details*), nunca versionadas; `.gitignore` cobre `*.tfvars`, `*.tfstate`, `.aws/`. |
| Limite de DPUs / tempo de sessão | 2 workers G.1X, `timeout = 30` min, `max_retries = 0`; primeiro rodar com `--volume 200000`. |

**Por que `terraform_data` e não CloudFormation:** o `aws_s3_bucket` do
provider 5.x faz, a cada `plan`/`apply`, ~15 leituras de configuração do bucket
(`GetBucketAccelerateConfiguration`, `GetBucketObjectLockConfiguration`,
`GetBucketReplication`...), e a SCP do Lab nega parte delas. O
`terraform_data` é do núcleo do Terraform (sem provider) e executa só as 3
chamadas de escrita de que o bucket precisa (privado + criptografado). A
alternativa `aws_cloudformation_stack` com `AWS::S3::Bucket` também cria o
bucket, mas o CloudFormation **não apaga bucket com objetos**: o `destroy`
falharia depois que o job gravasse a silver. Com o provisioner `when = destroy`,
o `terraform destroy` esvazia (`--force`) e remove o bucket. Custo: depende da
AWS CLI e de `bash` na máquina que roda o Terraform, e não há detecção de
*drift* do bucket.

## 1. Reprodução (do zero ao destroy)

Pré-requisitos: Terraform ≥ 1.5, AWS CLI v2, Python 3.10 com `requirements.txt`
(ou o container da prova), `bash`.

```bash
# 0. credenciais do Lab: AWS Details -> Show -> copiar para ~/.aws/credentials (perfil default)
export AWS_DEFAULT_REGION=us-east-1
bash aws-lab/scripts/aws.sh identidade                 # evidência 1 (conta mascarada)

# 1. dados (primeiro pequeno; depois o volume completo)
bash aws-lab/scripts/aws.sh gerar 200000               # teste rápido
# bash aws-lab/scripts/aws.sh gerar                    # 5.000.000 eventos

# 2. infra
cd aws-lab/infra
cp terraform.tfvars.example terraform.tfvars           # preencher ARN da LabRole e nome do bucket
terraform init
terraform fmt -check && terraform validate
terraform plan -out plano.tfplan
terraform apply plano.tfplan                           # evidência 2
terraform output
cd ../..

# 3. ingestão raw, ETL, catálogo e consulta
bash aws-lab/scripts/aws.sh upload                     # evidência 3 (s3 ls --summarize)
bash aws-lab/scripts/aws.sh job                        # evidência 4 (SUCCEEDED)
bash aws-lab/scripts/aws.sh crawler
bash aws-lab/scripts/aws.sh athena                     # evidência 5 + comparação de organização física

# 4. sempre ao fim de cada sessão
cd aws-lab/infra && terraform destroy                  # evidência 6 (esvazia e remove o bucket)
```

Para trocar para o volume completo: `rm -rf aws-lab/data/escala`, gerar de
novo sem argumento e repetir `upload` + `job` (o job grava em `overwrite`).

Execução local do mesmo job, sem AWS (avaliação da lógica silver/gold):

```bash
docker build -t prova-bigdata .
docker run --rm prova-bigdata bash aws-lab/scripts/rodar_local.sh 20000
# ou: python -m pytest tests/test_etl_job.py
```

## 2. Custo e dimensionamento

### 2.1 Workers do Glue Job

**Escolha: 2 workers `G.1X`** (1 DPU = 4 vCPU e 16 GB cada; 1 é o driver).

- O dataset em escala tem **~838 MB de JSON** processado pelo job (eventos
  654 MB + reviews ~150 MB + produtos ~35 MB). Medi o job em `local[2]` (2
  núcleos, 3,9 GB de RAM no container do meu notebook) com 1 M de eventos
  (167 MB de JSON, 1/5 da escala): **848 s**. A geração de 5 M de eventos no
  mesmo container esgotou a memória (o gerador mantém tudo em listas Python),
  por isso fiz a medição em 1/5 do volume — o gerador e o job são
  lineares no volume. Dois G.1X dão 8 vCPU e 32 GB: memória de sobra para o
  shuffle da deduplicação (`ROW_NUMBER` por `event_id`), que é exatamente o
  que faltou na máquina local.
- Glue cobra por DPU-hora com cobrança por segundo e **mínimo de 1 minuto**, e
  um job Spark exige **no mínimo 2 DPUs**. Com ~1 min de partida do cluster e
  ~1 GB de dado, 10 workers (padrão do console) custariam 5x mais DPU-hora para
  ganhar segundos — a maior parte do tempo é partida e escrita, não CPU.
- O Learner Lab limita DPUs concorrentes; 2 workers cabem com folga.
- Para o cenário de 1 TB abaixo, a escolha muda (G.2X com *auto scaling*).

### 2.2 Custo de ponta a ponta — cenário de 1 TB por base

Preços públicos da AWS em **us-east-1**, consultados em **08/12/2026**:

| Item | Preço unitário | Fonte |
|---|---|---|
| Glue ETL (Spark, Glue ≥ 2.0) | US$ 0,44 por DPU-hora, por segundo, mín. 1 min | https://aws.amazon.com/glue/pricing/ |
| Glue Crawler | US$ 0,44 por DPU-hora | https://aws.amazon.com/glue/pricing/ |
| Glue Data Catalog | 1 milhão de objetos e 1 milhão de requisições/mês grátis; depois US$ 1,00/100 mil objetos e US$ 1,00/milhão de requisições | https://aws.amazon.com/glue/pricing/ |
| Athena (SQL) | US$ 5,00 por TB escaneado, mínimo 10 MB por consulta | https://aws.amazon.com/athena/pricing/ |
| S3 Standard | US$ 0,023 por GB-mês (primeiros 50 TB) | https://aws.amazon.com/s3/pricing/ |
| S3 requisições | PUT/LIST US$ 0,005 por mil; GET US$ 0,0004 por mil | https://aws.amazon.com/s3/pricing/ |
| CloudWatch Logs | ingestão US$ 0,50/GB; armazenamento US$ 0,03/GB-mês | https://aws.amazon.com/cloudwatch/pricing/ |

**Premissas**

1. 4 bases (eventos, produtos, reviews, features) × **1 TB cada = 4 TB na raw**.
   O job atual processa eventos, produtos e reviews (3 TB); features é
   armazenada e catalogável, mas não transformada.
2. **Frequência:** carga completa **1x por mês** (reprocessamento total) +
   carga **diária incremental** de 1/30 do volume. Estimo os dois e somo.
3. **Throughput do Glue** extrapolado da minha medição local: **0,098 MB/s
   por núcleo** (167 MB em 848 s com 2 núcleos). É um valor **pessimista** (notebook,
   Docker sobre Windows, memória no limite), então o custo de Glue abaixo é um
   teto. Um DPU tem 4
   vCPU; aplico fator de eficiência de 0,7 (shuffle entre nós, leitura do S3)
   → **0,97 GB por DPU-hora**. (Substituir pelo `DPUSeconds` medido no
   Glue — `aws.sh job` imprime — quando a execução no Lab for feita.)
4. **Compressão:** silver em Parquet/Snappy ocupa **18,8%** do JSON
   (medido: 31,5 MB de silver para 167 MB de JSON, em 1 M de eventos). Gold é desprezível
   (agregados com < 4 mil linhas).
5. **Retenção:** raw 12 meses em S3 Standard (poderia ir a IA após 30 dias),
   silver e gold sempre quentes, logs 30 dias.
6. **Consultas:** 500 consultas/dia na gold (dashboards, 10 MB mínimo cada) e
   50 consultas/dia exploratórias na silver, cada uma lendo 1 mês de 1 coluna
   escalar + filtro (≈ 1/114 das partições × 3 de 9 colunas ≈ **0,65 GB**).

**Conta (por mês)**

| Etapa | Conta | US$/mês |
|---|---|---|
| Armazenamento raw | 4.096 GB × 0,023 | **94,21** |
| Armazenamento silver | 3.072 GB × 18,8% = 579 GB × 0,023 | **13,32** |
| Armazenamento gold + quarentena + resultados Athena | < 1 GB | 0,02 |
| Glue — carga completa mensal | 3.072 GB ÷ 0,97 GB/DPU-h = 3.171 DPU-h × 0,44 | **1.395,25** |
| Glue — 30 cargas incrementais | 30 × (102 GB ÷ 0,97) = 3.171 DPU-h × 0,44 | **1.395,25** |
| Glue Crawler (gold) | 31 execuções × ~2 min × 2 DPU ≈ 2,1 DPU-h × 0,44 | 0,91 |
| Data Catalog | ~10 tabelas, ~200 partições, < 1 milhão requisições | 0,00 (free tier) |
| Athena — gold | 500 × 30 × 10 MB = 150 GB = 0,146 TB × 5 | 0,73 |
| Athena — silver | 50 × 30 × 0,65 GB = 0,95 TB × 5 | **4,77** |
| S3 requisições | escrita: ~25 mil PUT/mês × 0,005/mil; leitura Glue+Athena: ~3 milhões GET × 0,0004/mil | 1,33 |
| CloudWatch Logs | ~2 GB/mês × 0,50 + armazenamento | 1,06 |
| **Total** | | **US$ 2.906,85** |

**O que domina o custo:** o **processamento no Glue** (96% do total),
metade na carga completa mensal e metade nas incrementais. Em segundo lugar
vem o **armazenamento da raw em JSON** (US$ 94/mês), porque JSON sem compressão
é ~5x maior que o Parquet da silver. Catálogo e crawler são desprezíveis, e o
Athena só pesa se alguém consultar a raw JSON. Mesmo que o throughput real do
Glue seja 5x melhor que a minha medição local, o Glue continua sendo o item
dominante (~US$ 560/mês).

**O que eu mudaria para reduzir:**

- **Não reprocessar tudo todo mês:** com cargas só incrementais (bookmarks do
  Glue ou partição por data de chegada), a linha "carga completa" some.
- **Ciclo de vida da raw:** mover para S3 Standard-IA após 30 dias e Glacier
  Instant Retrieval após 90 corta ~45–70% do armazenamento da raw, que é
  relida só em reprocessamento.
- **Compactar a raw na origem** (gzip no JSON): reduz armazenamento e leitura,
  mas gzip não é divisível — cada arquivo vira uma tarefa; exige arquivos de
  ~128–256 MB.
- **Glue Flex** (preço menor por DPU-hora para jobs não urgentes) na carga
  completa, e **auto scaling** para não pagar workers ociosos.
- **Athena:** nunca consultar a raw JSON (1 TB escaneado = US$ 5 por consulta);
  só silver particionada e gold.

## 3. Organização física dos dados (Athena)

Mesma tabela de eventos em duas organizações (criadas por `aws.sh athena`):

| | (A) `raw_events_json` | (B) `silver_events` |
|---|---|---|
| Formato | JSON Lines, texto, sem compressão | Parquet + Snappy (colunar) |
| Partição | nenhuma | `mes` (yyyy-MM), 23 partições na execução medida |
| Local | `raw/events/` | `silver/events/mes=.../` |

Consulta (mesma pergunta nas duas): eventos e receita por tipo em janeiro/2024.

```sql
-- A
SELECT event_type, COUNT(*) n, ROUND(SUM(price),2) receita
FROM raw_events_json WHERE ts BETWEEN 1704067200 AND 1706745599 GROUP BY event_type;
-- B
SELECT event_type, COUNT(*) n, ROUND(SUM(price),2) receita
FROM silver_events WHERE mes = '2024-01' GROUP BY event_type;
```

Medido no Learner Lab em 2026-12-09 (17:17–17:18 UTC), dataset de 1.000.000 de
eventos (`events.jsonl` = 130.050.877 bytes; silver/events = 26,3 MiB em 23
partições). Fonte: saída de `aws.sh athena` (`QueryExecution.Statistics`),
evidência `05-athena.png` e `evidencias/logs/`.

| Organização | Dados escaneados | Tempo de execução (engine) | Custo (US$ 5/TB) |
|---|---|---|---|
| (A) JSON sem partição | **130.053.535 bytes** (124,0 MiB — o arquivo inteiro) | **1.446 ms** | ≈ US$ 0,00065 |
| (B) Parquet particionado | **225.955 bytes** (220,7 KiB) | **817 ms** | US$ 0,00005 (cobra o mínimo de 10 MB) |
| Razão A/B | **≈ 575× menos bytes** | **≈ 1,8× mais rápido** | ≈ 12× (por causa do mínimo de 10 MB) |

As duas consultas devolveram exatamente o mesmo resultado (view 26.822 /
6.818.951,78; add_to_cart 13.367 / 3.389.190,83; purchase 4.451 / 1.142.550,90),
o que confirma que a silver não perdeu linhas válidas de janeiro/2024.

Observações sobre os números: a partição `mes=2024-01` tem 1.233.722 bytes, mas
o Athena leu só 225.955 — o restante são as colunas que a consulta não usa
(`event_id`, `user_id`, `product_id`, `ts`, `event_time`, `dt`). O ganho de tempo
é bem menor que o de bytes porque, nesse volume, o tempo é dominado pelo
overhead fixo de planejamento/agendamento do Athena (~0,5–1 s); o ganho de
**custo** é que escala linearmente com o volume.

**Por que a diferença ocorre:**

1. **Poda de partição:** o filtro `mes = '2024-01'` está na chave de partição;
   o Athena lista só a pasta `mes=2024-01/` (1 de 23) e nem abre os demais
   arquivos. No JSON, o filtro em `ts` é aplicado **depois** de ler e
   interpretar todas as linhas.
2. **Formato colunar:** o Parquet guarda cada coluna separada; a consulta usa
   2 colunas (`event_type`, `price`) e o Athena lê só esses blocos. No JSON,
   cada linha é lida inteira (6 campos, nomes de chave repetidos em toda linha).
3. **Compressão e tipos:** Snappy + codificação por dicionário (`event_type` tem
   3 valores) deixam a coluna minúscula; o JSON guarda números como texto e
   precisa ser *parseado*.
4. **Estatísticas:** o Parquet tem min/max por *row group*, o que permitiria
   pular blocos mesmo sem partição.

Consequência de custo: no cenário de 1 TB, a consulta (A) custaria US$ 5,00;
a (B), centavos.

## 4. IAM de menor privilégio (produção)

A LabRole do Lab é ampla. Em produção, o job usaria uma role própria
(`mercadofacil-glue-etl`), assumível só pelo Glue, com estas permissões (nada é
criado no Lab):

**Trust policy:** `Principal: {"Service": "glue.amazonaws.com"}`, ação
`sts:AssumeRole`, com condição `aws:SourceAccount = <conta>`.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Sid": "LerRaw",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::mercadofacil-lake/raw/*" },
    { "Sid": "LerScriptDoJob",
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::mercadofacil-lake/scripts/etl_job.py" },
    { "Sid": "ListarSoPrefixosUsados",
      "Effect": "Allow",
      "Action": ["s3:ListBucket"],
      "Resource": "arn:aws:s3:::mercadofacil-lake",
      "Condition": { "StringLike": { "s3:prefix": [
        "raw/*", "silver/*", "gold/*", "quarentena/*", "tmp/*" ] } } },
    { "Sid": "EscreverSilverGoldQuarentena",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject"],
      "Resource": [
        "arn:aws:s3:::mercadofacil-lake/silver/*",
        "arn:aws:s3:::mercadofacil-lake/gold/*",
        "arn:aws:s3:::mercadofacil-lake/quarentena/*",
        "arn:aws:s3:::mercadofacil-lake/tmp/*" ] },
    { "Sid": "Logs",
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": "arn:aws:logs:us-east-1:<conta>:log-group:/aws-glue/*" },
    { "Sid": "MetricasDoJob",
      "Effect": "Allow",
      "Action": ["cloudwatch:PutMetricData"],
      "Resource": "*",
      "Condition": { "StringEquals": { "cloudwatch:namespace": "Glue" } } }
  ]
}
```

Pontos de desenho:

- **Raw é somente leitura** para o job (sem `PutObject`/`DeleteObject` em
  `raw/*`): um bug no ETL não corrompe a fonte de reprocessamento.
- `DeleteObject` em silver/gold/quarentena existe porque o job grava em
  `overwrite`; com escrita só incremental, poderia sair.
- O **crawler** teria outra role: `s3:GetObject`/`ListBucket` só em `gold/*` e
  `glue:GetDatabase`, `glue:GetTable(s)`, `glue:CreateTable`, `glue:UpdateTable`,
  `glue:BatchCreatePartition`/`BatchGetPartition` restritos a
  `arn:aws:glue:us-east-1:<conta>:catalog`, `.../database/mercadofacil_lake` e
  `.../table/mercadofacil_lake/gold_*`, mais os mesmos logs.
- Se o bucket usasse SSE-KMS, as duas roles precisariam de `kms:Decrypt` /
  `kms:GenerateDataKey` só na chave do lake.
- Analistas no Athena: `athena:StartQueryExecution`/`GetQuery*` no workgroup,
  `glue:Get*` no catálogo, `s3:GetObject` em `gold/*` (e `silver/*` para
  engenharia) e escrita só em `athena-results/`.

## 5. Bônus

Não implementado. Candidato natural, se ativo no *AWS Details*: **Step
Functions** para encadear `upload → job → crawler` com retentativa, ou um
**gatilho do Glue** (`aws_glue_trigger` condicional) que dispara o crawler
quando o job termina em `SUCCEEDED` — elimina a etapa manual `aws.sh crawler`.

## 6. Evidências

Ver [`evidencias/README.md`](evidencias/README.md) — lista dos 6 prints
exigidos e como produzi-los com timestamp e conta mascarada.
