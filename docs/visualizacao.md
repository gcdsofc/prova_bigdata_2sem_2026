# Visualização

Gerei os gráficos com [`scripts/gerar_graficos.py`](../scripts/gerar_graficos.py)
a partir das saídas do pipeline (`dashboard_dataset.csv`, `event_counts.csv`,
`sentiment.csv`) na amostra e no volume de 1 M de eventos. O estágio `viz`
produz o `dashboard_dataset.csv` que alimenta o gráfico 1.

Princípios usados em todos: eixo de valor começando em zero, rótulo com o valor
exato na própria barra (o leitor não precisa estimar pela escala), uma cor de
destaque só para o que responde à pergunta e o restante em cinza.

---

## Gráfico 1 — Quais categorias concentram a receita?

![Receita por categoria — escala](img/receita_categoria_escala.png)

![Receita por categoria — amostra](img/receita_categoria_amostra.png)

- **Pergunta:** onde está a receita da MercadoFacil e quanto cada categoria
  representa do total do top 5? (decide onde investir estoque e mídia)
- **Leitura:** em escala a receita é **praticamente uniforme** — `moda` lidera
  com 20,22% e a última (`livros`) tem 19,86%, diferença de só 1,8% entre a 1ª e a
  5ª; na amostra (6 compras) `livros` parece dominar com 48,76%, o que é ruído
  de amostra pequena — decisões de mix não devem ser tomadas na amostra.
- **Por que barras horizontais:** comparação de magnitude entre poucas
  categorias nominais; o comprimento é o canal visual mais preciso, os nomes
  ficam legíveis na horizontal e a ordem por `rank` lê de cima para baixo. Descartei
  a pizza: com fatias de 19,9% a 20,2% os ângulos são indistinguíveis,
  enquanto o rótulo nas barras mostra a diferença exata.

## Gráfico 2 — Onde o funil perde clientes?

![Funil — escala](img/funil_escala.png)

![Funil — amostra](img/funil_amostra.png)

- **Pergunta:** de cada 100 interações, quantas chegam ao carrinho e quantas
  viram compra? (mede o tamanho da oportunidade de recuperar carrinhos)
- **Leitura:** com 1 M de eventos, 60,0% são visualizações, 30,0% carrinho e
  **10,0% compra** — para cada compra há 3 eventos de carrinho, ou seja, ~2 em
  cada 3 adições ao carrinho não viram compra: campanha de carrinho abandonado é
  a alavanca mais óbvia.
- **Por que barras horizontais ordenadas pelo funil:** o funil é uma sequência
  de etapas com volumes decrescentes; barras alinhadas à esquerda na ordem das
  etapas mostram a queda entre etapas sem a distorção de área dos gráficos de
  "funil" trapezoidais (cuja largura não é proporcional ao valor).

## Gráfico 3 (complementar) — O sentimento calculado bate com a nota?

![Sentimento por rating — escala](img/sentimento_rating_escala.png)

![Sentimento por rating — amostra](img/sentimento_rating_amostra.png)

- **Pergunta:** o sentimento por léxico (estágio `nlp`) é confiável como proxy
  da satisfação quando não há nota?
- **Leitura:** 100% das notas 1–2 saem `neg`, 100% das notas 3 saem `neu` e
  100% das notas 4–5 saem `pos`, tanto na amostra quanto em 1 M de reviews. A
  concordância perfeita é efeito do vocabulário fechado do gerador (9 frases),
  não prova de que o léxico funcionaria em texto real (ver `analise.md`).
- **Por que barras empilhadas a 100%:** a pergunta é sobre a **composição**
  de cada nota, não o volume; normalizar por nota deixa as 5 colunas
  comparáveis mesmo com quantidades diferentes (o `n` fica no eixo).
