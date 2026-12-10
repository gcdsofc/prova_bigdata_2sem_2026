# Modelo dimensional — MercadoFacil

DDL completo e consulta analítica em [`modelo-dimensional.sql`](modelo-dimensional.sql).

## Processo de negócio

O processo central é a **interação do cliente com produtos ao longo do funil**
(visualização → carrinho → compra). Receita, conversão e comportamento de
compra saem desse processo. As avaliações (reviews) são um segundo processo,
com grão próprio.

## Grão

| Tabela fato | Grão (uma linha por...) | Por quê |
|---|---|---|
| `fato_evento` | **evento individual** (`event_id`) de um usuário sobre um produto num instante | É o nível mais atômico que a fonte oferece. Qualquer agregado (receita por categoria, funil, receita diária) sai dele; agregar antes perderia a conversão por usuário e por hora. 5 M linhas em escala é pequeno para um DW colunar. |
| `fato_avaliacao` | **review individual** (`review_id`) | Rating e sentimento não têm `user_id` nem `ts` na fonte; misturá-los com eventos criaria um grão inconsistente. |
| `fato_receita_categoria_dia` (agregada) | categoria × dia | Tabela de desempenho para dashboards; equivale à gold `receita_diaria`/`receita_por_categoria`. Derivada, nunca carregada da fonte. |

## Dimensões

| Dimensão | Chave substituta | Chave natural | Atributos | Observação |
|---|---|---|---|---|
| `dim_tempo` | `sk_tempo` (`yyyymmddhh`) | — | data, hora, dia da semana, mês, trimestre, ano, fim de semana | Grão horário: eventos chegam a cada 60 s; hora é suficiente para sazonalidade intradiária e mantém a dimensão em ~83 mil linhas para 9,5 anos. |
| `dim_produto` | `sk_produto` | `product_id` | título, marca, categoria, preço de catálogo, vigência | **SCD tipo 2**: se o preço de catálogo ou a categoria mudam, abre nova versão; a receita histórica fica na categoria vigente na época. |
| `dim_categoria` | `sk_categoria` | `category` | nome, departamento | Pode ser *snowflake* de `dim_produto`; mantida separada porque `fato_receita_categoria_dia` aponta direto para ela. |
| `dim_usuario` | `sk_usuario` | `user_id` | `user_bucket` (user_id % 10), faixa de cliente | Só atributos **não identificáveis** (LGPD, ver `fundamentos.md`). |
| `dim_tipo_evento` | `sk_tipo_evento` | `event_type` | etapa do funil (1, 2, 3), `eh_compra` | Dimensão pequena (3 linhas) que dá ordem ao funil. |

Chaves substitutas (inteiros) isolam o DW de mudanças nas chaves da origem e
permitem o SCD 2 do produto. A chave degenerada `event_id` fica na fato para
rastreabilidade até a silver.

## Medidas

| Medida | Tabela | Tipo | Regra |
|---|---|---|---|
| `valor` | `fato_evento` | **aditiva** | `price` do evento (`DECIMAL(12,2)`) |
| `receita` | `fato_evento` | **aditiva** | `valor` se `event_type = purchase`, senão 0 — evita filtrar a cada consulta |
| `qtd_eventos` | `fato_evento` | aditiva | sempre 1 (contagens com `SUM`) |
| `indice_preco` | `fato_evento` | **não aditiva** | `price / preço de catálogo` (= `price_ratio`); usar `AVG` |
| `rating` | `fato_avaliacao` | não aditiva | 1..5; usar `AVG` |
| `taxa_conversao` | derivada | **não aditiva** | `SUM(compras) / SUM(eventos)` — calculada na consulta, nunca somada |

## Esquema (estrela)

```
                 dim_tempo
                     |
dim_usuario -- fato_evento -- dim_produto -- dim_categoria
                     |
              dim_tipo_evento

dim_produto -- fato_avaliacao
dim_categoria -- fato_receita_categoria_dia -- dim_tempo (dia)
```

Estrela (e não floco completo) porque o público são consultas ad hoc no
Athena/BI: menos joins por consulta e dimensões pequenas (o custo de repetir
`categoria` em `dim_produto` é desprezível: 250 mil linhas).

## Pergunta de negócio e consulta

> **"Em cada categoria, qual a taxa de conversão (compras / eventos) e a
> receita nos fins de semana versus dias úteis? Onde vale concentrar campanha
> de fim de semana?"**

A consulta (no final do `.sql`) cruza `fato_evento` com `dim_tempo`
(`eh_fim_de_semana`), `dim_produto`/`dim_categoria` e `dim_tipo_evento`, soma a
receita (aditiva) e calcula a conversão como razão de somas (não aditiva).

## Relação com o lake

| DW | Lake (AWS) |
|---|---|
| `fato_evento` | `silver/events` (mesmo grão, já tipado e deduplicado) |
| `dim_produto` | `silver/products` |
| `fato_avaliacao` | `silver/reviews` |
| `fato_receita_categoria_dia` | `gold/receita_diaria` + `gold/receita_por_categoria` |

O estágio `dw` do pipeline faz o último passo desse modelo — ranquear a fato
agregada por categoria com função de janela.
