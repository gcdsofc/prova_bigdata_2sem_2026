"""Estagio ml: arvore de decisao para prever conversao (configuracao fixa do enunciado)."""
from __future__ import annotations

from ..common import require_file, write_json

FEATURES = ["price", "price_ratio", "user_bucket"]
LABEL = "converteu"


def compute(input_path: str) -> float:
    import pandas as pd
    from sklearn.metrics import accuracy_score
    from sklearn.model_selection import train_test_split
    from sklearn.tree import DecisionTreeClassifier

    src = require_file(input_path, "features.parquet")
    df = pd.read_parquet(src)
    X = df[FEATURES]
    y = df[LABEL]
    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.3, random_state=42, shuffle=True
    )
    model = DecisionTreeClassifier(random_state=42)
    model.fit(X_train, y_train)
    acc = accuracy_score(y_test, model.predict(X_test))
    return round(float(acc), 4)


def run(input_path: str, output_path: str) -> None:
    write_json(output_path, {"accuracy": compute(input_path)})
