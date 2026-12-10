"""Gera os graficos de docs/img/ a partir das saidas do pipeline.

Uso (matplotlib nao faz parte da imagem da correcao; instale so para gerar):
    pip install matplotlib==3.8.4
    python scripts/gerar_graficos.py --artefatos <dir_amostra> [--escala <dir_escala>] --raw data/amostra

<dir_*> sao diretorios com as saidas dos estagios (MF_PIPELINE_KEEP);
--raw/--raw-escala: diretorio bruto ou o proprio reviews.jsonl.
"""
from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

AZUL, CINZA, VERDE, VERMELHO, AMARELO = "#2563eb", "#9ca3af", "#16a34a", "#dc2626", "#ca8a04"
plt.rcParams.update({"font.size": 11, "axes.spines.top": False, "axes.spines.right": False})


def _csv(p: Path) -> list[dict]:
    with p.open(encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def grafico_participacao(art: Path, out: Path, titulo_sufixo: str) -> None:
    rows = sorted(_csv(art / "dashboard_dataset.csv"), key=lambda r: int(r["rank"]), reverse=True)
    cats = [r["category"] for r in rows]
    rev = [float(r["revenue"]) for r in rows]
    pct = [float(r["pct_share"]) for r in rows]
    fig, ax = plt.subplots(figsize=(8, 0.6 * len(cats) + 1.8))
    cores = [CINZA] * (len(cats) - 1) + [AZUL]
    bars = ax.barh(cats, rev, color=cores)
    for b, v, p in zip(bars, rev, pct):
        ax.text(b.get_width(), b.get_y() + b.get_height() / 2, f"  R$ {v:,.2f}  ({p:.2f}%)".replace(",", "X").replace(".", ",").replace("X", "."),
                va="center", fontsize=10)
    ax.set_xlabel("Receita (R$)")
    ax.set_xlim(0, max(rev) * 1.45)
    ax.set_title(f"Receita e participação por categoria — top {len(cats)} {titulo_sufixo}", loc="left")
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    plt.close(fig)


def grafico_funil(art: Path, out: Path, titulo_sufixo: str) -> None:
    ec = {r["event_type"]: int(r["count"]) for r in _csv(art / "event_counts.csv")}
    etapas = ["view", "add_to_cart", "purchase"]
    nomes = ["Visualização", "Carrinho", "Compra"]
    vals = [ec.get(e, 0) for e in etapas]
    total = sum(vals)
    fig, ax = plt.subplots(figsize=(8, 3.6))
    bars = ax.barh(nomes[::-1], vals[::-1], color=[VERDE, AMARELO, CINZA])
    for b, v in zip(bars, vals[::-1]):
        ax.text(b.get_width(), b.get_y() + b.get_height() / 2,
                f"  {v:,}".replace(",", ".") + f"  ({100 * v / total:.1f}% dos eventos)", va="center", fontsize=10)
    ax.set_xlim(0, max(vals) * 1.5)
    ax.set_xlabel("Número de eventos")
    ax.set_title(f"Funil de eventos {titulo_sufixo}", loc="left")
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    plt.close(fig)


def grafico_sentimento_rating(art: Path, raw: Path, out: Path, titulo_sufixo: str) -> None:
    sent = {r["review_id"]: r["sentiment"] for r in _csv(art / "sentiment.csv")}
    ratings: dict[int, dict[str, int]] = {k: {"neg": 0, "neu": 0, "pos": 0} for k in range(1, 6)}
    src = raw if raw.is_file() else raw / "reviews.jsonl"
    with src.open(encoding="utf-8") as fh:
        for line in fh:
            r = json.loads(line)
            if r["review_id"] in sent:
                ratings[int(r["rating"])][sent[r["review_id"]]] += 1
    xs = list(range(1, 6))
    fig, ax = plt.subplots(figsize=(8, 4))
    base = [0] * 5
    for s, cor, nome in (("neg", VERMELHO, "negativo"), ("neu", CINZA, "neutro"), ("pos", VERDE, "positivo")):
        vals = [ratings[x][s] for x in xs]
        tot = [sum(ratings[x].values()) or 1 for x in xs]
        pct = [100 * v / t for v, t in zip(vals, tot)]
        ax.bar(xs, pct, bottom=base, color=cor, label=nome)
        base = [b + p for b, p in zip(base, pct)]
    ax.set_xticks(xs, [f"{x} ★\n(n={sum(ratings[x].values())})" for x in xs])
    ax.set_ylabel("% das reviews")
    ax.set_ylim(0, 100)
    ax.legend(title="Sentimento (léxico)", bbox_to_anchor=(1.01, 1), loc="upper left")
    ax.set_title(f"Sentimento calculado por rating {titulo_sufixo}", loc="left")
    fig.tight_layout()
    fig.savefig(out, dpi=150)
    plt.close(fig)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--artefatos", required=True, type=Path)
    ap.add_argument("--raw", required=True, type=Path)
    ap.add_argument("--escala", type=Path)
    ap.add_argument("--raw-escala", type=Path)
    ap.add_argument("--saida", type=Path, default=Path("docs/img"))
    a = ap.parse_args()
    a.saida.mkdir(parents=True, exist_ok=True)
    grafico_participacao(a.artefatos, a.saida / "receita_categoria_amostra.png", "(amostra)")
    grafico_funil(a.artefatos, a.saida / "funil_amostra.png", "(amostra, 60 eventos)")
    grafico_sentimento_rating(a.artefatos, a.raw, a.saida / "sentimento_rating_amostra.png", "(amostra)")
    if a.escala:
        grafico_participacao(a.escala, a.saida / "receita_categoria_escala.png", "(escala, 1 M de eventos)")
        grafico_funil(a.escala, a.saida / "funil_escala.png", "(escala, 1 M de eventos)")
        if a.raw_escala:
            grafico_sentimento_rating(a.escala, a.raw_escala, a.saida / "sentimento_rating_escala.png", "(escala, 1 M de eventos)")
    print("graficos gravados em", a.saida)


if __name__ == "__main__":
    main()
