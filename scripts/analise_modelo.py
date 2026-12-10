"""Metricas para docs/analise.md: modelo vs linhas de base e sentimento vs rating.

    python scripts/analise_modelo.py <features.parquet> <reviews.jsonl> <sentiment.csv>
"""
import sys

import pandas as pd
from sklearn.dummy import DummyClassifier
from sklearn.metrics import accuracy_score, confusion_matrix, f1_score, precision_score, recall_score
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier

feat, reviews, sent = sys.argv[1:4]
df = pd.read_parquet(feat)
print("linhas", len(df), "taxa de conversao", round(df.converteu.mean(), 4))
X, y = df[["price", "price_ratio", "user_bucket"]], df["converteu"]
Xtr, Xte, ytr, yte = train_test_split(X, y, test_size=0.3, random_state=42, shuffle=True)
for nome, m in [("arvore", DecisionTreeClassifier(random_state=42)),
                ("maioria", DummyClassifier(strategy="most_frequent")),
                ("aleatorio_estratificado", DummyClassifier(strategy="stratified", random_state=42))]:
    m.fit(Xtr, ytr)
    p = m.predict(Xte)
    print(f"{nome}: acc={accuracy_score(yte, p):.4f} prec={precision_score(yte, p, zero_division=0):.4f} "
          f"rec={recall_score(yte, p, zero_division=0):.4f} f1={f1_score(yte, p, zero_division=0):.4f} "
          f"acc_treino={accuracy_score(ytr, m.predict(Xtr)):.4f}")
    if nome == "arvore":
        print("matriz de confusao [[TN FP][FN TP]]", confusion_matrix(yte, p).tolist())
        print("profundidade", m.get_depth(), "folhas", m.get_n_leaves())
# vazamento: event_type_idx sozinho
Xl = df[["event_type_idx"]]
a, b, c, d = train_test_split(Xl, y, test_size=0.3, random_state=42, shuffle=True)
print("so event_type_idx: acc=", round(DecisionTreeClassifier(random_state=42).fit(a, c).score(b, d), 4))

rv = pd.read_json(reviews, lines=True)
s = pd.read_csv(sent)
m = rv.merge(s, on="review_id")
print(pd.crosstab(m.rating, m.sentiment))
esperado = m.rating.map(lambda r: "pos" if r >= 4 else "neg" if r <= 2 else "neu")
print("concordancia sentimento x faixa de rating:", round((esperado == m.sentiment).mean(), 4))
print("rating medio por sentimento:", m.groupby("sentiment").rating.mean().round(2).to_dict())
print("textos distintos:", rv.text.nunique())
