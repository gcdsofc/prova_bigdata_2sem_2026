"""Fonte editavel do desenho de arquitetura (diagrama como codigo).

    pip install matplotlib==3.8.4
    python docs/img/arquitetura.py      # gera docs/img/arquitetura.png
"""
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402

fig, ax = plt.subplots(figsize=(17, 10.5))
ax.set_xlim(0, 170)
ax.set_ylim(-1, 105)
ax.axis("off")

C = {
    "fonte": "#fef3c7", "local": "#dbeafe", "nuvem": "#ffedd5", "consumo": "#dcfce7",
    "borda_local": "#2563eb", "borda_nuvem": "#ea580c", "texto": "#111827",
}


def caixa(x, y, w, h, titulo, corpo="", cor="#ffffff", borda="#374151", fs=9.5):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.2",
                                fc=cor, ec=borda, lw=1.3))
    ax.text(x + w / 2, y + h - 2.2, titulo, ha="center", va="top", fontsize=fs + 0.5,
            weight="bold", color=C["texto"])
    if corpo:
        ax.text(x + w / 2, y + h - 5.6, corpo, ha="center", va="top", fontsize=fs - 1, color="#374151",
                linespacing=1.35)


def seta(x1, y1, x2, y2, rotulo="", cor="#374151", estilo="-|>", rad=0.0, dy=1.2):
    ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle=estilo, mutation_scale=14,
                                 color=cor, lw=1.4, connectionstyle=f"arc3,rad={rad}"))
    if rotulo:
        ax.text((x1 + x2) / 2, (y1 + y2) / 2 + dy, rotulo, ha="center", fontsize=8, color=cor,
                bbox=dict(fc="white", ec="none", pad=0.6))


def caminho(pontos, rotulo="", cor="#374151", pos_rotulo=None):
    xs, ys = zip(*pontos)
    ax.plot(xs[:-1], ys[:-1], color=cor, lw=1.4)
    ax.plot(xs[-2:-1], ys[-2:-1], color=cor)
    seta(xs[-2], ys[-2], xs[-1], ys[-1], cor=cor)
    if rotulo:
        x, y = pos_rotulo
        ax.text(x, y, rotulo, ha="center", fontsize=8, color=cor, bbox=dict(fc="white", ec="none", pad=0.6))


def regiao(x, y, w, h, titulo, borda, cor):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.6,rounding_size=2",
                                fc=cor, ec=borda, lw=2, ls="--", alpha=0.35))
    ax.text(x + 1.5, y + h - 1.5, titulo, ha="left", va="top", fontsize=12, weight="bold", color=borda)


ax.text(85, 103, "MercadoFacil — arquitetura da plataforma de dados", ha="center", va="top",
        fontsize=16, weight="bold")

# ----------------------------------------------------------------- camadas (legenda)
for i, (nome, cor) in enumerate((("Origem", C["fonte"]), ("Processamento local", C["local"]),
                                 ("Processamento na nuvem (AWS us-east-1)", C["nuvem"]),
                                 ("Consumo", C["consumo"]))):
    ax.add_patch(FancyBboxPatch((4 + i * 40, 94.5), 3, 2, boxstyle="round,pad=0.2", fc=cor, ec="#374151"))
    ax.text(8.5 + i * 40, 95.5, nome, va="center", fontsize=9)

# ----------------------------------------------------------------- ORIGEM
caixa(2, 40, 22, 46, "Origem", "gerar_dados.py\n(seed 42, deterministico)\n\nevents .jsonl/.parquet\nproducts .json/.parquet\n"
      "reviews.jsonl\ntitles.txt\nfeatures.parquet\n\namostra: 60 eventos\nescala: 5 M eventos", C["fonte"])

# ----------------------------------------------------------------- LOCAL
regiao(28, 4, 66, 86, "LOCAL — Docker (Py 3.10 + JDK 17), sem rede", C["borda_local"], C["local"])
caixa(31, 70, 18, 13, "wordcount", "MapReduce\nmap/shuffle/reduce", C["local"])
caixa(51, 70, 18, 13, "stream", "Spark Structured\nStreaming", C["local"])
caixa(71, 70, 20, 13, "nosql", "colecao de documentos\n$group", C["local"])
caixa(31, 53, 18, 13, "rdd", "Spark RDD\nreduceByKey", C["local"])
caixa(51, 53, 18, 13, "sql", "Spark SQL\nJOIN + GROUP BY", C["local"])
caixa(71, 53, 20, 13, "ml / nlp", "scikit-learn\nlexico", C["local"])
caixa(51, 36, 18, 12, "dw", "SQLite\nROW_NUMBER()", C["local"])
caixa(71, 36, 20, 12, "viz", "pct_share\n+ graficos PNG", C["local"])
caixa(31, 36, 18, 12, "pipeline", "orquestra tudo\n1 SparkSession", C["local"])
caixa(31, 8, 60, 22, "Job ETL em modo local (mesmo codigo do Glue)",
      "aws-lab/job/etl_job.py sobre volume pequeno + registros sujos injetados\n"
      "raw -> silver (regras + quarentena) -> gold   |   valida a logica sem AWS", C["local"], fs=9.5)
seta(60, 53, 60, 48.5, "")
seta(69, 42, 71, 42, "")
seta(24, 63, 30.5, 63, "arquivos", dy=1.5)

# ----------------------------------------------------------------- NUVEM
regiao(98, 4, 70, 86, "NUVEM — AWS Learner Lab (us-east-1, LabRole)", C["borda_nuvem"], C["nuvem"])
caixa(101, 72, 64, 12, "Terraform (provider aws 5.31.0)",
      "terraform_data + AWS CLI (bucket) | Glue database, job, crawler | Athena workgroup", C["nuvem"])
caixa(101, 50, 20, 17, "S3 raw/", "arquivos originais\numa pasta por base\n(JSON, Parquet, txt)", C["nuvem"])
caixa(123, 50, 20, 17, "Glue Job", "glueetl 4.0\n2 x G.1X\nPySpark", C["nuvem"])
caixa(145, 50, 20, 17, "S3 silver/ + quarentena/", "Parquet tipado\nparticao por mes\nrejeitados + motivo", C["nuvem"], fs=8.5)
caixa(145, 28, 20, 16, "S3 gold/", "receita_por_categoria\nfunil_por_categoria\nreceita_diaria\nsentimento_por_produto", C["nuvem"], fs=8.5)
caixa(123, 28, 20, 16, "Glue Crawler", "le a gold\ncria tabelas\ngold_*", C["nuvem"])
caixa(101, 28, 20, 16, "Glue Data\nCatalog", "\nbanco\nmercadofacil_lake", C["nuvem"])
caixa(101, 8, 64, 14, "CloudWatch Logs", "logs e metricas do job (DPU-segundos, tempo) | evidencias em aws-lab/evidencias/", C["nuvem"])
seta(121, 58.5, 122.5, 58.5, "")
seta(143, 58.5, 144.5, 58.5, "")
seta(155, 50, 155, 44.5, "")
seta(145, 36, 143.5, 36, "")
seta(123, 36, 121.5, 36, "")
seta(133, 72, 133, 67.5, "provisiona", dy=0)
caminho([(13, 86.5), (13, 92), (96, 92), (96, 58.5), (100.5, 58.5)], "aws s3 cp (dataset em escala -> raw/)", C["borda_nuvem"], (60, 91.4))

# ----------------------------------------------------------------- CONSUMO
caixa(2, 4, 22, 30, "Consumo", "", C["consumo"])
caixa(4, 18, 18, 11, "API HTTP", "./run.sh api\nGET /resumo ...", "#ffffff", fs=8.5)
caixa(4, 6, 18, 10, "Athena", "SQL sobre a gold\n(workgroup)", "#ffffff", fs=8.5)
seta(31, 40, 22.5, 25, "CSV/JSON finais", cor=C["borda_local"], dy=2)
caminho([(100.5, 36), (96, 36), (96, 1.5), (13, 1.5), (13, 5.5)], "SQL via catalogo (gold_*)", C["borda_nuvem"], (60, 0.9))

out = Path(__file__).with_name("arquitetura.png")
fig.savefig(out, dpi=140, bbox_inches="tight")
print("gravado:", out)
