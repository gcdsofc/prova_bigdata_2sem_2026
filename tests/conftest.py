import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
AMOSTRA = ROOT / "data" / "amostra"
sys.path.insert(0, str(ROOT / "src"))


def run_stage(stage: str, inp, out=None, timeout=600) -> subprocess.CompletedProcess:
    cmd = ["bash", str(ROOT / "run.sh"), stage, "--input", str(inp)]
    if out is not None:
        cmd += ["--output", str(out)]
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd="/")


@pytest.fixture(scope="session")
def amostra() -> Path:
    return AMOSTRA


@pytest.fixture(scope="session")
def outputs(tmp_path_factory) -> Path:
    """Executa todos os estagios encadeados uma vez e devolve o diretorio de saida."""
    out = tmp_path_factory.mktemp("saidas")
    plan = [
        ("wordcount", AMOSTRA / "titles.txt", "wordcount.csv"),
        ("stream", AMOSTRA / "events.jsonl", "event_counts.csv"),
        ("nosql", AMOSTRA / "products.json", "catalog_query.json"),
        ("rdd", AMOSTRA / "events.jsonl", "revenue_by_user.csv"),
        ("sql", AMOSTRA, "revenue_by_category.csv"),
        ("ml", AMOSTRA / "features.parquet", "ml_metrics.json"),
        ("nlp", AMOSTRA / "reviews.jsonl", "sentiment.csv"),
        ("dw", out / "revenue_by_category.csv", "top_categories.csv"),
        ("viz", out / "top_categories.csv", "dashboard_dataset.csv"),
        ("pipeline", AMOSTRA, "pipeline_summary.json"),
    ]
    codes = {}
    for stage, inp, name in plan:
        res = run_stage(stage, inp, out / name)
        codes[stage] = res.returncode
        if res.returncode != 0:
            print(res.stdout, res.stderr, file=sys.stderr)
    (out / "_codes.txt").write_text(repr(codes))
    return out
