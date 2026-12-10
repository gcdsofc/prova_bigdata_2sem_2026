# Regras da camada silver

Implementei as regras em [`job/etl_job.py`](job/etl_job.py) (`silver_events`,
`silver_products`, `silver_reviews`).

## Princípios

1. **Ler tudo como texto, tipar depois.** A raw é lida com schema explícito
   em que todos os campos são `STRING` (e `_corrupt_record` para linhas que
   não são JSON). Assim, um `user_id = "abc"` não vira `null` silenciosamente:
   ele é detectado e rejeitado com motivo.
2. **Um motivo por registro, com prioridade.** Cada registro recebe o
   **primeiro** motivo aplicável na ordem da tabela abaixo (ex.: JSON quebrado
   antes de nulo, nulo antes de tipo). Isso torna a quarentena determinística e
   fácil de agregar.
3. **Nada é descartado em silêncio.** Todo registro rejeitado vai para
   `quarentena/<tabela>/` (JSON Lines) com as colunas `_raw` (registro original),
   `motivo` e `rejeitado_em`. `silver + quarentena = raw` (conferido no teste
   local).
4. **Deduplicação depois da validação.** Só registros válidos disputam a
   chave; a cópia mantida é a de menor `ts` (o evento que chegou primeiro).

## events (`silver/events`, Parquet particionado por `mes`)

| Código | Regra | Por quê |
|---|---|---|
| `E1_json_malformado` | Linha que não é um objeto JSON válido | Linha truncada na ingestão; não há como recuperar campos |
| `E2_<campo>_nulo` | `event_id`, `user_id`, `product_id`, `event_type`, `price` ou `ts` ausente/nulo (ou `event_id` vazio) | Todos são necessários para receita, funil ou chave |
| `E3_<campo>_tipo_invalido` | `user_id`, `product_id`, `ts` não inteiros; `price` não numérico | Evita cast para `null` e chaves de junção quebradas |
| `E4_event_type_fora_do_dominio` | `event_type` (após `trim` + minúsculas) fora de `view`, `add_to_cart`, `purchase` | O funil só tem esses 3 estados; outro valor contaminaria contagens |
| `E5_preco_nao_positivo` | `price <= 0` | Preço zero/negativo distorce receita (estorno não é evento deste fluxo) |
| `E5_preco_acima_do_teto` | `price > 100000` | Sanidade: catálogo vai de R$ 10 a R$ 500 (± 10%); 100 mil indica erro de unidade (centavos) |
| `E6_event_id_duplicado` | Segunda ocorrência em diante do mesmo `event_id` | Reenvio do produtor (at-least-once); contaria receita em dobro |

Transformações aplicadas aos válidos: tipos `long`/`double`, `price`
arredondado a 2 casas, `event_type` normalizado, colunas derivadas
`event_time` (timestamp UTC), `dt` (data) e `mes` (`yyyy-MM`, partição).

## products (`silver/products`)

| Código | Regra |
|---|---|
| `P1_product_id_nulo` / `P1_category_nula` | Chave ou categoria ausente (sem categoria o produto não entra na receita por categoria) |
| `P2_product_id_tipo_invalido` / `P2_price_tipo_invalido` | Não inteiro / não numérico |
| `P3_preco_nao_positivo` | `price <= 0` |
| `P4_product_id_duplicado` | Mais de um documento com o mesmo `product_id` (mantém um, determinístico) |

Normalização: `category` em minúsculas e sem espaços nas pontas.

## reviews (`silver/reviews`)

| Código | Regra |
|---|---|
| `R1_review_id_nulo` | Sem chave |
| `R2_product_id_invalido` / `R2_rating_tipo_invalido` | Nulo ou não inteiro |
| `R3_rating_fora_de_1_a_5` | Escala da loja é 1 a 5 |
| `R4_review_id_duplicado` | Mesma review enviada mais de uma vez |

## O que a silver **não** rejeita (decisão consciente)

- **Evento com `product_id` sem produto no catálogo**: fica na silver. A gold
  usa *inner join* (mesma regra do estágio `sql`), então ele não entra na
  receita por categoria, mas continua disponível para o funil por usuário e
  para auditoria de catálogo.
- **Preço do evento diferente do preço de catálogo**: o gerador aplica variação
  de ±10% (promoção/frete); não é erro.

## Verificação local

`bash aws-lab/scripts/rodar_local.sh 20000` gera 20 mil eventos, injeta um
registro inválido por regra (`scripts/injetar_sujeira.py`) e roda o job. O teste
`tests/test_etl_job.py` confere que cada motivo aparece na quarentena, que a
silver não tem `event_id` repetido e que a gold `receita_por_categoria` é igual
ao cálculo independente feito com pandas sobre os dados limpos.
