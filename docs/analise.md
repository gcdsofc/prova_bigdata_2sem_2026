# Análise dos resultados

Amostra: `data/amostra` (seed 42, 60 eventos). Escala: `gerar_dados.py --modo
escala --seed 42 --volume 1000000` (1 M de eventos, 1/5 do padrão; a geração de
5 M esgotou a memória do meu container — ver `fundamentos.md`). Calculei as métricas do
modelo com [`scripts/analise_modelo.py`](../scripts/analise_modelo.py).

## 1. Resultados do pipeline (`pipeline_summary.json`)

| Chave | Amostra (60 eventos) | Escala (1 M de eventos) |
|---|---|---|
| `event_counts` | view 40 · add_to_cart 14 · purchase 6 | view 600.322 · add_to_cart 299.835 · purchase 99.843 |
| `products_por_categoria` | eletronicos 4 · livros 3 · moda 3 | casa 10.028 · eletronicos 9.936 · esporte 9.977 · livros 10.041 · moda 10.018 |
| `usuarios_com_receita` | 6 | 50 |
| `categorias_ranqueadas` | livros, eletronicos, moda | moda, esporte, eletronicos, casa, livros |
| `top_category` | livros | moda |
| `ml_accuracy` | 0,9444 | 0,8102 |
| `sentiment_counts` | neg 10 · neu 3 · pos 2 | neg 83.098 · neu 82.942 · pos 83.960 |

Receita por categoria (top 5, `dashboard_dataset.csv`):

| Amostra | receita | % | Escala (1 M) | receita | % |
|---|---|---|---|---|---|
| livros | 885,52 | 48,76 | moda | 5.131.745,77 | 20,22 |
| eletronicos | 679,58 | 37,42 | esporte | 5.084.259,08 | 20,03 |
| moda | 251,16 | 13,83 | eletronicos | 5.083.652,57 | 20,03 |
| | | | casa | 5.040.652,12 | 19,86 |
| | | | livros | 5.040.458,20 | 19,86 |

Leitura: a amostra **não representa** a escala. Com 6 compras, a amostra só
tem 3 das 5 categorias e um ranking oposto (livros 1º na amostra, 5º em
escala). Em escala as proporções convergem para o que o gerador sorteia
(funil 60/30/10, categorias ~20% cada, 50 usuários). Ou seja, a amostra serve
para testar **regras** (formato, ordenação, arredondamento), não para tirar
conclusões de negócio.

## 2. Avaliação crítica do modelo

### Linha de base escolhida: classe majoritária

Escolhi como linha de base o **classificador de classe majoritária** (sempre
prever "não converte"), porque:

- o rótulo é desbalanceado (10% de compras): é a forma mais barata de obter
  acurácia alta, e qualquer modelo útil precisa superá-la;
- é a decisão que o negócio tomaria sem modelo ("ninguém compra");
- complementei com um **classificador aleatório estratificado** (sorteia
  10% de "compra"), que mostra o que se obtém sem informação alguma.

| Modelo | Acurácia | Precisão (compra) | Recall (compra) | F1 (compra) | Acurácia no treino |
|---|---|---|---|---|---|
| Árvore — amostra (18 no teste) | **0,9444** | 1,00 | 0,50 | 0,67 | 1,00 |
| Maioria — amostra | 0,8889 | — | 0,00 | 0,00 | 0,90 |
| Árvore — escala (300 mil no teste) | **0,8102** | 0,099 | 0,111 | **0,105** | **0,9999** |
| Maioria — escala | **0,8998** | — | 0,00 | 0,00 | 0,90 |
| Aleatório estratificado — escala | 0,8204 | 0,100 | 0,099 | 0,100 | 0,82 |

Matriz de confusão da árvore em escala: TN 239.735 · FP 30.212 · FN 26.726 · TP 3.327.
Árvore com **profundidade 115 e 122.081 folhas**.

**Conclusão: o modelo não tem valor preditivo.**

1. Em escala, a árvore (0,8102) fica **9 pontos abaixo** da linha de base de
   maioria (0,8998) e **abaixo até do sorteio estratificado** (0,8204). Seu F1
   para compra (0,105) é igual ao do sorteio (0,100).
2. O motivo está nos dados: no gerador, `price` é o preço de catálogo vezes um
   ruído uniforme de ±10% e o `user_id` é sorteado — **nenhum dos dois depende
   de o evento ser compra**. As três features (`price`, `price_ratio`,
   `user_bucket`) são independentes do rótulo.
3. A árvore sem limite de profundidade **decora o ruído**: 99,99% de acerto no
   treino, 122 mil folhas para 700 mil linhas. Com features sem sinal, ela
   prevê "compra" em ~10% dos casos ao acaso; a acurácia esperada é
   0,9·0,9 + 0,1·0,1 = **0,82** — exatamente o que se mede (0,8102 / 0,8204).
4. Na amostra, 0,9444 parece bom, mas é **17 acertos em 18**, com uma única
   compra prevista corretamente; um evento a mais ou a menos muda a acurácia
   em 5,6 pontos. Não é evidência de nada.
5. **Acurácia é a métrica errada** para este problema: o que importa é achar
   os 10% que compram (recall/precisão da classe positiva, ou AUC-PR).

O que eu faria: (a) limitar a árvore (`max_depth`, `min_samples_leaf`) e
validar com *cross-validation* estratificada; (b) reportar F1/AUC-PR contra a
linha de base; (c) principalmente, **construir features com sinal**: histórico
do usuário (nº de views/carrinhos anteriores na sessão), tempo desde o último
evento, desconto relativo à média do produto — e só com informação disponível
**antes** do evento.

### Por que `event_type_idx` não pode ser feature

`event_type_idx` é o índice de `event_type` (0 = view, 1 = add_to_cart,
2 = purchase) e o rótulo é `converteu = 1 se event_type == purchase`. Logo
`converteu = (event_type_idx == 2)`: a feature **é o rótulo recodificado**
(vazamento de alvo / *target leakage*). Medi: uma árvore só com
`event_type_idx` acerta **100%** na amostra e em escala. Esse modelo é inútil
na prática, porque para saber o `event_type` de um evento é preciso esperar que
ele aconteça — no momento da previsão (antes da compra), a informação não
existe. Qualquer acurácia obtida com ela mede o vazamento, não a capacidade de
prever.

## 3. Sentimento calculado × `rating`

| rating | neg | neu | pos |
|---|---|---|---|
| 1 | 41.742 | 0 | 0 |
| 2 | 41.356 | 0 | 0 |
| 3 | 0 | 82.942 | 0 |
| 4 | 0 | 0 | 41.816 |
| 5 | 0 | 0 | 42.144 |

(escala, 250 mil reviews; na amostra: rating 1–2 → 10 `neg`, 3 → 3 `neu`, 4 → 2 `pos`.)

- Concordância entre sentimento e faixa de nota (1–2 neg, 3 neu, 4–5 pos):
  **100%** na amostra e em escala. Rating médio: `neg` 1,5 · `neu` 3,0 · `pos` 4,5.
- O léxico **não distingue 4 de 5** nem 1 de 2: as duas notas de cada polo
  vêm das mesmas frases. Sentimento serve como proxy de faixa, não de nota.
- A concordância perfeita é um artefato do dado: há só **9 frases** possíveis
  (7 na amostra) e o gerador escolhe a nota **a partir** do sentimento da frase.
  O léxico do enunciado contém exatamente as palavras dessas frases. Em texto
  real esse número cairia muito.

## 4. Limitações da abordagem de sentimento

1. **Negação:** "nao recomendo" conta 1 negativo (`nao`) + 1 positivo
   (`recomendo`) = empate → `neu`. Só acerta na frase do gerador porque ela tem
   mais 2 negativos ("pessimo quebrou").
2. **Ambiguidade e contexto:** `muito`, `super`, `bem` e `bastante` são
   intensificadores, não sentimento: "muito ruim" vira empate (1 x 1).
   "rapido" (masculino) não está no léxico, só "rapida".
3. **Tokenização ingênua:** `str.split()` não remove pontuação nem normaliza
   caixa e acentos: "Ótima!", "otima," e "ótima" não casam com `otima`.
4. **Léxico fechado:** palavras fora da lista (gírias, "top", "lixo", emojis,
   ironia) são ignoradas; reviews sem nenhuma palavra do léxico viram `neu`.
5. **Sem intensidade:** "excelente" e "bem" valem o mesmo +1; não há escala.

Melhorias, em ordem de custo: (a) normalizar texto (minúsculas, remover
acentos e pontuação) e tratar negação (inverter a polaridade dos 2–3 tokens
após "nao"/"nunca"); (b) léxico com pesos para português (ex.: OpLexicon,
SentiLex-PT) e intensificadores como multiplicadores; (c) usar o `rating` como
rótulo e treinar um classificador supervisionado (TF-IDF + regressão
logística) — os 1,25 M de reviews em escala são dados rotulados de graça;
(d) para texto real, um modelo pré-treinado em português (BERTimbau),
avaliado contra o rating em amostra estratificada.
