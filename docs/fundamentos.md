# Fundamentos de Big Data — MercadoFacil

Medi os números com `scripts/rodar_escala.sh` e com a amostra (`data/amostra`,
seed 42). Gerei e medi diretamente o `events.jsonl` em escala (5.000.000
eventos); as demais bases eu medi com `--volume 1000000` e
multiplicadas por 5, porque a geração completa esgotou os 3,9 GB de RAM do meu
container (o gerador é linear no volume: o `events.jsonl` de 1 M tem 130,05 MB
e o de 5 M, 653,95 MB — razão 5,03).

## 1. Por que é um problema de Big Data

Escolhi os **3 Vs clássicos (Volume, Velocidade, Variedade)** mais
**Veracidade**, porque são os que mudam decisões de arquitetura aqui. Valor
aparece como consequência (seção final). Para cada V, a métrica escolhida é a
que afeta diretamente uma decisão do projeto.

### Volume — métrica: bytes e linhas por base, e crescimento

| Base | Linhas (escala) | Tamanho (escala) |
|---|---|---|
| `events.jsonl` | 5.000.000 | **653,9 (medido) MB** |
| `events.parquet` | 5.000.000 | ~75,3 MB |
| `products.json` | 250.000 | ~35,1 MB |
| `products.parquet` | 250.000 | ~3,2 MB |
| `reviews.jsonl` | 1.250.000 | ~149,5 MB |
| `features.parquet` | 5.000.000 | ~48,0 MB |
| `titles.txt` | 250.000 | 5,2 (medido) MB |
| **Total** | | **~970 MB** |

- **Por que essa métrica:** ela define se o dado cabe na memória de uma
  máquina. A geração em Python puro de 5 M eventos usou ~3 GB de RAM (o
  container de 3,9 GB ficou no limite); a amostra tem 60 eventos (7,7 KB) — um
  fator de **~83 mil vezes**. O gerador cresce **linearmente** com o volume
  (`products = volume/20`, `reviews = volume/4`): dobrar o volume de eventos
  dobra todas as bases. O cenário de custo de `aws-lab/nuvem.md` (1 TB por
  base, 4 TB) é ~4.200 vezes o dataset em escala — só processável distribuído.
- **Medido:** no meu container (2 núcleos), o pipeline local levou ~100 s na
  amostra (quase tudo partida da JVM do Spark) e ~11 min com 1 M de eventos; o
  job ETL levou 848 s para 1 M. Extrapolando linearmente, 5 M levariam ~1 h
  numa máquina — e 1 TB, semanas. É o ponto em que uma máquina deixa de servir.

### Velocidade — métrica: eventos por unidade de tempo

- `ts` avança 60 s por evento (1 evento/min), então 5 M eventos cobrem
  **3.472 dias (~9,5 anos)**; por isso a silver é particionada por mês (~44 mil
  eventos por partição).
- **Por que essa métrica:** a taxa de chegada decide entre lote e fluxo. Para
  um marketplace real, 1 evento/min é baixo; o mesmo código de streaming
  (estágio `stream`) processou a amostra em micro-lotes de 20 eventos, e
  escalar a velocidade é trocar a fonte de arquivos por Kafka sem mudar a
  consulta.

### Variedade — métrica: formatos e tipos de dado

- **4 formatos** (JSON Lines, array JSON, Parquet, texto livre) e **3 tipos**
  de dado: estruturado (eventos, features), semiestruturado (catálogo de
  documentos) e não estruturado (`text` das reviews, títulos).
- **Por que essa métrica:** cada formato pede uma ferramenta: Parquet → Spark
  SQL, documentos → modelo NoSQL, texto → NLP/MapReduce. É isso que justifica
  um lake com camadas em vez de um único banco relacional.

### Veracidade — métrica: inconsistências encontradas

- Os textos das reviews vêm de só **9 frases distintas** (7 na amostra) e o
  sentimento léxico concorda com a faixa de rating em **100%** dos casos (amostra
  e 1 M) — coerência perfeita demais para dado real (ver `analise.md`). Ao
  mesmo tempo, "recomendo" aparece em reviews positivas **e** em
  `"pessimo quebrou rapido nao recomendo"`: a veracidade do sinal depende do
  contexto, que o léxico ignora.
- 3.472 dias de eventos com só **50 usuários** (`user_id` 1000–1049): é um
  dado sintético, e um sistema real teria bots, duplicatas e preços inválidos —
  por isso a silver tem regras de veracidade explícitas (`REGRAS_SILVER.md`) e
  quarentena.

### Valor

Receita por categoria, funil e sentimento respondem perguntas de negócio
diretamente (ver `analise.md`): com 1 M de eventos, `moda` lidera com
20,22% da receita das 5 categorias (R$ 5,13 milhões).

## 2. Estratégia de escalabilidade

**Escolha: escalabilidade horizontal (*scale-out*) com processamento
distribuído e armazenamento separado do processamento** — S3 como lake +
Spark (Glue) como computação elástica, sob demanda.

Justificativa ligada aos dados:

- O volume cresce linearmente e as bases (1 TB cada no cenário de custo) não
  cabem na memória de uma máquina; com *scale-up* o limite é a maior instância
  disponível e o custo cresce mais que linearmente.
- O processamento é em lote e **embaraçosamente paralelo** até o shuffle:
  validar e tipar uma linha não depende das outras. Só a deduplicação e as
  agregações precisam de shuffle, e são por chave (`event_id`, `category`),
  que o Spark particiona.
- Separar armazenamento (S3) de computação (Glue) permite pagar o cluster só
  durante o job (minutos) e manter o dado barato e durável o tempo todo.

**Trade-offs:**

| Ganho | Custo |
|---|---|
| Escala quase linear com o número de workers | Partida do cluster (~1 min no Glue) — inútil para dados pequenos (na amostra, o Spark gasta mais tempo subindo do que processando) |
| Tolerância a falhas (tarefas reexecutadas) | Shuffle pela rede: `ROW_NUMBER` por `event_id` move todos os eventos |
| Paga por uso | Latência maior que um banco OLTP; não serve para consulta pontual em tempo real (para isso, a API lê agregados prontos) |
| Mesmo código local e na nuvem | Depuração distribuída mais difícil; mais componentes (catálogo, crawler) |

Desbalanceamento (*skew*) é um risco concreto aqui: só 50 usuários e 5
categorias — agregar por usuário/categoria concentra dados em poucas chaves.
O `reduceByKey` (combine local) e as agregações parciais do Spark resolvem para
somas; para joins com chave dominante usaria *salting*.

## 3. Riscos éticos e de privacidade

**Norma de referência: LGPD (Lei 13.709/2018).** Também o Código de Defesa do
Consumidor (art. 43, bancos de dados de consumidores) e o Marco Civil da
Internet (art. 15, guarda de registros de acesso por 6 meses).

| Dado | Por que exige cuidado | Base na LGPD |
|---|---|---|
| `user_id` + `ts` + `product_id` | É **dado pessoal** mesmo sem nome: identifica indiretamente uma pessoa e forma um **perfil de comportamento** (o que viu, quando, quanto gastou). | Art. 5º, I (dado pessoal); art. 12, §2º (dados usados para perfil comportamental são pessoais) |
| Histórico de compras por categoria | Categorias podem revelar **dados sensíveis** por inferência (saúde, religião, orientação sexual — ex.: um livro ou medicamento). | Art. 5º, II e art. 11 (dado sensível) |
| `text` das reviews | Texto livre pode conter nome, telefone, endereço digitados pelo cliente. | Art. 6º, III (necessidade) |
| Modelo de conversão | Decisão automatizada (ex.: preço ou oferta diferente por perfil) pode discriminar. | Art. 20 (revisão de decisões automatizadas); art. 6º, IX (não discriminação) |

**Medidas adotadas ou que eu adotaria:**

1. **Base legal e finalidade:** execução de contrato (pedido) e legítimo
   interesse (análise agregada de vendas, art. 7º, IX), com teste de
   balanceamento documentado; marketing personalizado só com consentimento.
2. **Minimização:** a gold é **agregada** (categoria, dia, produto) — não tem
   `user_id`. A API só expõe agregados. `dim_usuario` só tem `user_bucket`.
3. **Pseudonimização:** em produção, `user_id` na silver seria substituído por
   HMAC-SHA256 com chave em KMS (permite junções, impede reverter sem a chave).
4. **Segurança (art. 46):** bucket privado com *block public access* e
   criptografia SSE (feito no Terraform); IAM de menor privilégio (raw
   somente leitura, ver `nuvem.md`); credenciais nunca versionadas.
5. **Retenção e eliminação (art. 15–16):** raw com ciclo de vida (ex.: 12
   meses), quarentena 90 dias; `terraform destroy` apaga tudo no Lab.
6. **Direitos do titular (art. 18):** acesso/eliminação exigem localizar todos
   os registros de um `user_id` — a partição por mês e a chave pseudonimizada
   permitem reescrever só as partições afetadas.
7. **Texto livre:** mascarar e-mails/telefones (regex) antes da silver; o NLP
   só precisa dos tokens do léxico.
8. **Modelo:** não usar o score para diferenciar preço por pessoa; registrar
   features usadas (`price`, `price_ratio`, `user_bucket` — sem atributos
   sensíveis) e permitir revisão humana.

## HDFS — blocos e espaço do `events.jsonl` em escala

`events.jsonl` em escala: **653.947.457 bytes = 623,65 MiB**
(MB do HDFS = MiB, 1 MiB = 1.048.576 bytes).

**Blocos (128 MiB):**

```
nº de blocos = ceil(623,65 MiB / 128 MiB) = ceil(4,8723) = 5 blocos
  → 4 blocos cheios de 128 MiB + 1 bloco final de 111,65 MiB
```

O último bloco **não** ocupa 128 MiB no disco: o HDFS grava só os bytes reais.

**Espaço bruto com replicação 3:**

```
espaço bruto = tamanho × fator = 623,65 MiB × 3 = 1.870,96 MiB ≈ 1,83 GiB
réplicas de bloco = 5 × 3 = 15 réplicas no cluster
```

**O que cada parâmetro garante:**

- **Tamanho de bloco (128 MiB):** unidade de distribuição e de paralelismo.
  Cada bloco vira, por padrão, um *input split* → uma tarefa de map; aqui
  seriam **5 mappers** em paralelo. Bloco grande reduz a quantidade de
  metadados no NameNode (que guarda tudo em memória: ~150 bytes por bloco) e
  torna a leitura sequencial (o tempo de busca no disco fica pequeno frente à
  transferência). Bloco pequeno demais = NameNode sobrecarregado e tarefas
  curtas demais; grande demais = pouco paralelismo.
- **Fator de replicação (3):** **durabilidade e disponibilidade** — o arquivo
  sobrevive à perda de até 2 DataNodes que tenham as réplicas de um bloco. A
  política padrão põe 1 réplica no nó local e 2 em outro *rack*, sobrevivendo
  à queda de um rack inteiro. Também melhora a **localidade**: o escalonador
  tem 3 nós candidatos para rodar a tarefa onde o dado já está. O preço é
  **3x o espaço** e 3x a escrita na rede.
