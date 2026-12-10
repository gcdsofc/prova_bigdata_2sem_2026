"""Job ETL da MercadoFacil: raw -> silver (validada + quarentena) -> gold.

Roda em dois ambientes com o MESMO codigo:

* **AWS Glue 4.0** (Spark 3.3, ``glueetl``): parametros chegam como
  ``--raw_path s3://.../raw/ --lake_path s3://.../``.
* **Local** (container da prova, Spark 3.5)::

      python aws-lab/job/etl_job.py --raw_path <dir_raw> --lake_path <dir_saida>

O script usa apenas PySpark (sem ``awsglue``), por isso e portavel. Quando o
modulo ``awsglue`` existe, o job tambem faz ``Job.init/commit`` para registrar
a execucao no Glue.

Camadas gravadas em ``<lake_path>``:

* ``silver/events``    Parquet tipado, deduplicado, particionado por ``mes`` (yyyy-MM)
* ``silver/products``  Parquet tipado e deduplicado
* ``silver/reviews``   Parquet tipado e validado
* ``quarentena/<tabela>``  registros rejeitados + coluna ``motivo``
* ``gold/receita_por_categoria``  (mesma regra do estagio ``sql``)
* ``gold/funil_por_categoria``    views/carrinho/compras e taxa de conversao
* ``gold/receita_diaria``         receita e pedidos por dia
* ``gold/sentimento_por_produto`` rating medio e n. de reviews por produto

As regras estao documentadas em ``aws-lab/REGRAS_SILVER.md``.
"""
from __future__ import annotations

import sys
import time

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

EVENT_TYPES = ("view", "add_to_cart", "purchase")
MAX_PRICE = 100_000.0  # teto de sanidade para preco unitario (R$)


# ----------------------------------------------------------------------------
# Parametros (compativel com Glue e com execucao local)
# ----------------------------------------------------------------------------
def parse_args(argv: list[str]) -> dict:
    defaults = {"raw_path": None, "lake_path": None, "JOB_NAME": "mercadofacil-etl",
                "write_mode": "overwrite", "events_path": None, "products_path": None,
                "reviews_path": None}
    args = dict(defaults)
    i = 0
    while i < len(argv):
        tok = argv[i]
        if tok.startswith("--"):
            key = tok[2:]
            if "=" in key:
                key, val = key.split("=", 1)
                i += 1
            elif i + 1 < len(argv) and not argv[i + 1].startswith("--"):
                val = argv[i + 1]
                i += 2
            else:
                val, i = "true", i + 1
            args[key] = val
        else:
            i += 1
    if not args["raw_path"] or not args["lake_path"]:
        raise SystemExit("uso: etl_job.py --raw_path <raw> --lake_path <lake>")
    for k in ("raw_path", "lake_path"):
        args[k] = args[k].rstrip("/")
    # Layout padrao (local): arquivos soltos em raw/. No S3 cada base fica na sua pasta
    # (raw/events/, raw/products/, ...) e os caminhos chegam por parametro.
    args["events_path"] = args["events_path"] or f"{args['raw_path']}/events.jsonl"
    args["products_path"] = args["products_path"] or f"{args['raw_path']}/products.json"
    args["reviews_path"] = args["reviews_path"] or f"{args['raw_path']}/reviews.jsonl"
    return args


def get_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("mercadofacil-etl")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


# ----------------------------------------------------------------------------
# Silver: tipagem + validacao + quarentena
# ----------------------------------------------------------------------------
def _first_reason(*conds) -> F.Column:
    """Primeiro motivo de rejeicao que se aplica (ordem = prioridade)."""
    expr = F.lit(None).cast("string")
    for cond, reason in reversed(conds):
        expr = F.when(cond, F.lit(reason)).otherwise(expr)
    return expr


def _is_int_text(c: str) -> F.Column:
    return F.col(c).rlike(r"^-?[0-9]+$")


def _is_num_text(c: str) -> F.Column:
    return F.col(c).rlike(r"^-?[0-9]+(\.[0-9]+)?([eE][-+]?[0-9]+)?$")


def silver_events(spark: SparkSession, path: str):
    """Le events.jsonl com todos os campos como texto e aplica as regras E1..E7."""
    raw = (
        spark.read.schema(
            "event_id STRING, user_id STRING, product_id STRING, event_type STRING, "
            "price STRING, ts STRING, _corrupt_record STRING")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .json(path)
    )
    raw = raw.withColumn("_raw", F.coalesce(F.col("_corrupt_record"), F.to_json(F.struct(
        "event_id", "user_id", "product_id", "event_type", "price", "ts"))))
    raw = raw.withColumn("event_type", F.lower(F.trim(F.col("event_type"))))

    reason = _first_reason(
        (F.col("_corrupt_record").isNotNull(), "E1_json_malformado"),
        (F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""), "E2_event_id_nulo"),
        (F.col("user_id").isNull(), "E2_user_id_nulo"),
        (F.col("product_id").isNull(), "E2_product_id_nulo"),
        (F.col("event_type").isNull(), "E2_event_type_nulo"),
        (F.col("price").isNull(), "E2_price_nulo"),
        (F.col("ts").isNull(), "E2_ts_nulo"),
        (~_is_int_text("user_id"), "E3_user_id_tipo_invalido"),
        (~_is_int_text("product_id"), "E3_product_id_tipo_invalido"),
        (~_is_int_text("ts"), "E3_ts_tipo_invalido"),
        (~_is_num_text("price"), "E3_price_tipo_invalido"),
        (~F.col("event_type").isin(*EVENT_TYPES), "E4_event_type_fora_do_dominio"),
        (F.col("price").cast("double") <= 0, "E5_preco_nao_positivo"),
        (F.col("price").cast("double") > MAX_PRICE, "E5_preco_acima_do_teto"),
    )
    staged = raw.withColumn("motivo", reason)

    typed = (
        staged.filter(F.col("motivo").isNull())
        .select(
            F.trim("event_id").alias("event_id"),
            F.col("user_id").cast("long").alias("user_id"),
            F.col("product_id").cast("long").alias("product_id"),
            F.col("event_type"),
            F.round(F.col("price").cast("double"), 2).alias("price"),
            F.col("ts").cast("long").alias("ts"),
            F.col("_raw"),
        )
    )
    # E6: duplicatas por event_id -> mantem a primeira ocorrencia (menor ts, depois menor _raw).
    w = Window.partitionBy("event_id").orderBy(F.col("ts").asc(), F.col("_raw").asc())
    ranked = typed.withColumn("_rn", F.row_number().over(w))
    dups = ranked.filter("_rn > 1").select(F.col("_raw"), F.lit("E6_event_id_duplicado").alias("motivo"))
    good = (
        ranked.filter("_rn = 1").drop("_rn", "_raw")
        .withColumn("event_time", F.to_timestamp(F.from_unixtime("ts")))
        .withColumn("dt", F.to_date("event_time"))
        .withColumn("mes", F.date_format("event_time", "yyyy-MM"))
    )
    rejected = staged.filter(F.col("motivo").isNotNull()).select("_raw", "motivo").unionByName(dups)
    return good, rejected


def silver_products(spark: SparkSession, path: str):
    raw = spark.read.option("multiLine", True).schema(
        "product_id STRING, category STRING, brand STRING, price STRING, title STRING"
    ).json(path)
    raw = raw.withColumn("_raw", F.to_json(F.struct(*raw.columns)))
    reason = _first_reason(
        (F.col("product_id").isNull(), "P1_product_id_nulo"),
        (~_is_int_text("product_id"), "P2_product_id_tipo_invalido"),
        (F.col("category").isNull() | (F.trim("category") == ""), "P1_category_nula"),
        (F.col("price").isNull() | ~_is_num_text("price"), "P2_price_tipo_invalido"),
        (F.col("price").cast("double") <= 0, "P3_preco_nao_positivo"),
    )
    staged = raw.withColumn("motivo", reason)
    typed = staged.filter(F.col("motivo").isNull()).select(
        F.col("product_id").cast("long").alias("product_id"),
        F.lower(F.trim("category")).alias("category"),
        F.trim("brand").alias("brand"),
        F.round(F.col("price").cast("double"), 2).alias("price"),
        F.col("title"),
        F.col("_raw"),
    )
    w = Window.partitionBy("product_id").orderBy(F.col("_raw"))
    ranked = typed.withColumn("_rn", F.row_number().over(w))
    dups = ranked.filter("_rn > 1").select("_raw", F.lit("P4_product_id_duplicado").alias("motivo"))
    good = ranked.filter("_rn = 1").drop("_rn", "_raw")
    rejected = staged.filter(F.col("motivo").isNotNull()).select("_raw", "motivo").unionByName(dups)
    return good, rejected


def silver_reviews(spark: SparkSession, path: str):
    raw = spark.read.schema(
        "review_id STRING, product_id STRING, rating STRING, text STRING"
    ).json(path)
    raw = raw.withColumn("_raw", F.to_json(F.struct(*raw.columns)))
    reason = _first_reason(
        (F.col("review_id").isNull(), "R1_review_id_nulo"),
        (F.col("product_id").isNull() | ~_is_int_text("product_id"), "R2_product_id_invalido"),
        (F.col("rating").isNull() | ~_is_int_text("rating"), "R2_rating_tipo_invalido"),
        (~F.col("rating").cast("int").between(1, 5), "R3_rating_fora_de_1_a_5"),
    )
    staged = raw.withColumn("motivo", reason)
    typed = staged.filter(F.col("motivo").isNull()).select(
        "review_id",
        F.col("product_id").cast("long").alias("product_id"),
        F.col("rating").cast("int").alias("rating"),
        F.coalesce(F.col("text"), F.lit("")).alias("text"),
        "_raw",
    )
    w = Window.partitionBy("review_id").orderBy("_raw")
    ranked = typed.withColumn("_rn", F.row_number().over(w))
    dups = ranked.filter("_rn > 1").select("_raw", F.lit("R4_review_id_duplicado").alias("motivo"))
    good = ranked.filter("_rn = 1").drop("_rn", "_raw")
    rejected = staged.filter(F.col("motivo").isNotNull()).select("_raw", "motivo").unionByName(dups)
    return good, rejected


# ----------------------------------------------------------------------------
# Gold
# ----------------------------------------------------------------------------
def gold_tables(spark: SparkSession, events: DataFrame, products: DataFrame,
                reviews: DataFrame) -> dict[str, DataFrame]:
    events.createOrReplaceTempView("s_events")
    products.createOrReplaceTempView("s_products")
    reviews.createOrReplaceTempView("s_reviews")

    receita_por_categoria = spark.sql("""
        SELECT p.category, CAST(ROUND(SUM(e.price), 2) AS DECIMAL(18,2)) AS revenue,
               COUNT(*) AS pedidos
        FROM s_events e JOIN s_products p ON e.product_id = p.product_id
        WHERE e.event_type = 'purchase'
        GROUP BY p.category
    """)
    funil_por_categoria = spark.sql("""
        SELECT p.category,
               SUM(CASE WHEN e.event_type = 'view' THEN 1 ELSE 0 END)        AS views,
               SUM(CASE WHEN e.event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS carrinhos,
               SUM(CASE WHEN e.event_type = 'purchase' THEN 1 ELSE 0 END)    AS compras,
               CAST(ROUND(100.0 * SUM(CASE WHEN e.event_type = 'purchase' THEN 1 ELSE 0 END)
                    / COUNT(*), 2) AS DECIMAL(9,2)) AS taxa_conversao_pct
        FROM s_events e JOIN s_products p ON e.product_id = p.product_id
        GROUP BY p.category
    """)
    receita_diaria = spark.sql("""
        SELECT dt, CAST(ROUND(SUM(price), 2) AS DECIMAL(18,2)) AS revenue,
               COUNT(*) AS pedidos, COUNT(DISTINCT user_id) AS compradores
        FROM s_events WHERE event_type = 'purchase'
        GROUP BY dt
    """)
    sentimento_por_produto = spark.sql("""
        SELECT r.product_id, p.category, COUNT(*) AS n_reviews,
               CAST(ROUND(AVG(r.rating), 2) AS DECIMAL(4,2)) AS rating_medio
        FROM s_reviews r LEFT JOIN s_products p ON r.product_id = p.product_id
        GROUP BY r.product_id, p.category
    """)
    return {
        "receita_por_categoria": receita_por_categoria,
        "funil_por_categoria": funil_por_categoria,
        "receita_diaria": receita_diaria,
        "sentimento_por_produto": sentimento_por_produto,
    }


# ----------------------------------------------------------------------------
# Orquestracao
# ----------------------------------------------------------------------------
def run(events_path: str, products_path: str, reviews_path: str, lake_path: str,
        mode: str = "overwrite") -> dict:
    spark = get_spark()
    t0 = time.time()
    stats: dict = {}

    ev, ev_bad = silver_events(spark, events_path)
    pr, pr_bad = silver_products(spark, products_path)
    rv, rv_bad = silver_reviews(spark, reviews_path)

    # Particao mensal: 5 M eventos (1/min) cobrem ~114 meses -> ~44 mil linhas por particao.
    # Particionar por dia geraria ~3,5 mil particoes de ~1.440 linhas (arquivos pequenos demais).
    (ev.repartition("mes").write.mode(mode).partitionBy("mes")
       .parquet(f"{lake_path}/silver/events"))
    pr.write.mode(mode).parquet(f"{lake_path}/silver/products")
    rv.write.mode(mode).parquet(f"{lake_path}/silver/reviews")
    for name, bad in (("events", ev_bad), ("products", pr_bad), ("reviews", rv_bad)):
        (bad.withColumn("rejeitado_em", F.current_timestamp())
            .coalesce(1).write.mode(mode).json(f"{lake_path}/quarentena/{name}"))

    # Gold le a silver ja gravada (Parquet), o que corta a linhagem e evita reprocessar o JSON.
    s_ev = spark.read.parquet(f"{lake_path}/silver/events")
    s_pr = spark.read.parquet(f"{lake_path}/silver/products")
    s_rv = spark.read.parquet(f"{lake_path}/silver/reviews")
    for name, df in gold_tables(spark, s_ev, s_pr, s_rv).items():
        df.coalesce(1).write.mode(mode).parquet(f"{lake_path}/gold/{name}")
        stats[f"gold.{name}"] = spark.read.parquet(f"{lake_path}/gold/{name}").count()

    stats["silver.events"] = s_ev.count()
    stats["silver.products"] = s_pr.count()
    stats["silver.reviews"] = s_rv.count()
    for name in ("events", "products", "reviews"):
        try:
            q = spark.read.json(f"{lake_path}/quarentena/{name}")
            stats[f"quarentena.{name}"] = q.count() if q.columns else 0
        except Exception:  # diretorio sem registros (nenhum rejeitado)
            stats[f"quarentena.{name}"] = 0
    stats["segundos"] = round(time.time() - t0, 1)
    return stats


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    job = None
    try:  # executando dentro do Glue
        from awsglue.context import GlueContext  # type: ignore
        from awsglue.job import Job  # type: ignore
        from pyspark.context import SparkContext

        glue_ctx = GlueContext(SparkContext.getOrCreate())
        job = Job(glue_ctx)
        job.init(args["JOB_NAME"], args)
    except ImportError:
        pass
    stats = run(args["events_path"], args["products_path"], args["reviews_path"],
                args["lake_path"], args["write_mode"])
    for k in sorted(stats):
        print(f"[etl] {k} = {stats[k]}")
    if job is not None:
        job.commit()
    return 0


if __name__ == "__main__":
    # O Glue 4.0 marca o job como FAILED em qualquer SystemExit, inclusive sys.exit(0);
    # por isso so encerramos explicitamente quando ha erro.
    rc = main()
    if rc:
        sys.exit(rc)
