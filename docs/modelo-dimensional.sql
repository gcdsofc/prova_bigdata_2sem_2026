-- =============================================================================
-- Modelo dimensional da MercadoFacil (esquema estrela)
-- SQL ANSI (testado em SQLite 3 e compativel com PostgreSQL/Redshift com
-- ajustes minimos de tipos).
-- =============================================================================

-- ----------------------------- Dimensoes ------------------------------------
CREATE TABLE dim_tempo (
    sk_tempo          INTEGER      PRIMARY KEY,   -- yyyymmddhh
    data              DATE         NOT NULL,
    hora              SMALLINT     NOT NULL CHECK (hora BETWEEN 0 AND 23),
    dia_semana        SMALLINT     NOT NULL CHECK (dia_semana BETWEEN 1 AND 7), -- 1 = domingo
    nome_dia_semana   VARCHAR(10)  NOT NULL,
    eh_fim_de_semana  BOOLEAN      NOT NULL,
    mes               SMALLINT     NOT NULL,
    trimestre         SMALLINT     NOT NULL,
    ano               SMALLINT     NOT NULL
);

CREATE TABLE dim_categoria (
    sk_categoria      INTEGER      PRIMARY KEY,
    categoria         VARCHAR(50)  NOT NULL UNIQUE,   -- chave natural
    departamento      VARCHAR(50)
);

CREATE TABLE dim_produto (                         -- SCD tipo 2
    sk_produto        INTEGER      PRIMARY KEY,
    product_id        INTEGER      NOT NULL,        -- chave natural
    titulo            VARCHAR(200),
    marca             VARCHAR(50),
    sk_categoria      INTEGER      NOT NULL REFERENCES dim_categoria (sk_categoria),
    preco_catalogo    DECIMAL(12,2) NOT NULL,
    valido_de         DATE         NOT NULL,
    valido_ate        DATE         NOT NULL DEFAULT '9999-12-31',
    eh_atual          BOOLEAN      NOT NULL DEFAULT TRUE
);
CREATE UNIQUE INDEX ux_dim_produto_versao ON dim_produto (product_id, valido_de);

CREATE TABLE dim_usuario (
    sk_usuario        INTEGER      PRIMARY KEY,
    user_id           INTEGER      NOT NULL UNIQUE, -- pseudonimo; sem dados pessoais
    user_bucket       SMALLINT     NOT NULL,         -- user_id % 10
    faixa_cliente     VARCHAR(20)                    -- ex.: novo / recorrente / vip
);

CREATE TABLE dim_tipo_evento (
    sk_tipo_evento    SMALLINT     PRIMARY KEY,
    event_type        VARCHAR(20)  NOT NULL UNIQUE,
    etapa_funil       SMALLINT     NOT NULL,         -- 1 view, 2 add_to_cart, 3 purchase
    eh_compra         BOOLEAN      NOT NULL
);

INSERT INTO dim_tipo_evento VALUES
    (1, 'view',        1, FALSE),
    (2, 'add_to_cart', 2, FALSE),
    (3, 'purchase',    3, TRUE);

-- ----------------------------- Fatos ----------------------------------------
-- Grao: um evento (event_id).
CREATE TABLE fato_evento (
    event_id          VARCHAR(32)  PRIMARY KEY,      -- chave degenerada
    sk_tempo          INTEGER      NOT NULL REFERENCES dim_tempo (sk_tempo),
    sk_usuario        INTEGER      NOT NULL REFERENCES dim_usuario (sk_usuario),
    sk_produto        INTEGER      NOT NULL REFERENCES dim_produto (sk_produto),
    sk_tipo_evento    SMALLINT     NOT NULL REFERENCES dim_tipo_evento (sk_tipo_evento),
    ts_epoch          BIGINT       NOT NULL,
    qtd_eventos       SMALLINT     NOT NULL DEFAULT 1,  -- aditiva
    valor             DECIMAL(12,2) NOT NULL,           -- aditiva
    receita           DECIMAL(12,2) NOT NULL,           -- aditiva (0 se nao for compra)
    indice_preco      DECIMAL(8,4)                      -- nao aditiva (price / preco_catalogo)
);
CREATE INDEX ix_fato_evento_tempo   ON fato_evento (sk_tempo);
CREATE INDEX ix_fato_evento_produto ON fato_evento (sk_produto);

-- Grao: uma review (review_id).
CREATE TABLE fato_avaliacao (
    review_id         VARCHAR(32)  PRIMARY KEY,
    sk_produto        INTEGER      NOT NULL REFERENCES dim_produto (sk_produto),
    rating            SMALLINT     NOT NULL CHECK (rating BETWEEN 1 AND 5), -- nao aditiva
    qtd_tokens        INTEGER      NOT NULL,
    sentimento        VARCHAR(3)   NOT NULL CHECK (sentimento IN ('pos', 'neu', 'neg'))
);

-- Agregada (derivada de fato_evento): grao categoria x dia.
CREATE TABLE fato_receita_categoria_dia (
    sk_categoria      INTEGER      NOT NULL REFERENCES dim_categoria (sk_categoria),
    data              DATE         NOT NULL,
    receita           DECIMAL(14,2) NOT NULL,
    pedidos           INTEGER      NOT NULL,
    eventos           INTEGER      NOT NULL,
    PRIMARY KEY (sk_categoria, data)
);

-- =============================================================================
-- Consulta analitica
-- Pergunta: em cada categoria, qual a taxa de conversao e a receita em fins de
-- semana versus dias uteis? Onde vale concentrar campanha de fim de semana?
-- =============================================================================
SELECT
    c.categoria,
    CASE WHEN t.eh_fim_de_semana THEN 'fim_de_semana' ELSE 'dia_util' END   AS periodo,
    SUM(f.qtd_eventos)                                                       AS eventos,
    SUM(CASE WHEN te.eh_compra THEN f.qtd_eventos ELSE 0 END)                AS compras,
    ROUND(100.0 * SUM(CASE WHEN te.eh_compra THEN f.qtd_eventos ELSE 0 END)
          / SUM(f.qtd_eventos), 2)                                           AS taxa_conversao_pct,
    SUM(f.receita)                                                           AS receita,
    ROUND(SUM(f.receita) / COUNT(DISTINCT t.data), 2)                        AS receita_media_por_dia,
    RANK() OVER (PARTITION BY CASE WHEN t.eh_fim_de_semana THEN 1 ELSE 0 END
                 ORDER BY SUM(f.receita) DESC)                               AS rank_no_periodo
FROM fato_evento f
JOIN dim_tempo       t  ON t.sk_tempo       = f.sk_tempo
JOIN dim_produto     p  ON p.sk_produto     = f.sk_produto
JOIN dim_categoria   c  ON c.sk_categoria   = p.sk_categoria
JOIN dim_tipo_evento te ON te.sk_tipo_evento = f.sk_tipo_evento
WHERE t.ano = 2024
GROUP BY c.categoria, CASE WHEN t.eh_fim_de_semana THEN 'fim_de_semana' ELSE 'dia_util' END,
         CASE WHEN t.eh_fim_de_semana THEN 1 ELSE 0 END
ORDER BY c.categoria, periodo;
