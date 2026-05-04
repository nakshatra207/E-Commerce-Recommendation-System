"""
Train behavior models using pandas + scikit-learn + TensorFlow.
"""

from __future__ import annotations

import argparse
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler
from tensorflow import keras
from tensorflow.keras import layers


def load_data(path: Path) -> pd.DataFrame:
    df = pd.read_csv(path, low_memory=False)
    df["price"] = pd.to_numeric(df["price"], errors="coerce").fillna(0.0)
    df["rating"] = pd.to_numeric(df["rating"], errors="coerce").fillna(0.0)
    df["purchase_label"] = (df["interaction_type"].astype(str) == "purchase").astype(int)
    return df


def train_sklearn(df: pd.DataFrame, output_dir: Path) -> float:
    features = ["price", "rating", "device_type", "interaction_type"]
    target = "purchase_label"
    work = df[features + [target]].dropna()
    X = work[features]
    y = work[target]

    pre = ColumnTransformer(
        transformers=[
            ("num", StandardScaler(), ["price", "rating"]),
            ("cat", OneHotEncoder(handle_unknown="ignore"), ["device_type", "interaction_type"]),
        ]
    )
    model = Pipeline(
        steps=[
            ("pre", pre),
            ("clf", LogisticRegression(max_iter=400)),
        ]
    )
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)
    model.fit(X_train, y_train)
    probs = model.predict_proba(X_test)[:, 1]
    auc = roc_auc_score(y_test, probs)
    output_dir.mkdir(parents=True, exist_ok=True)
    joblib.dump(model, output_dir / "purchase_propensity_sklearn.joblib")
    return float(auc)


def train_tensorflow(df: pd.DataFrame, output_dir: Path) -> float:
    work = df[["price", "rating", "purchase_label"]].dropna()
    X = work[["price", "rating"]].values.astype("float32")
    y = work["purchase_label"].values.astype("float32")
    if len(X) < 100:
        return 0.0

    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42, stratify=y)
    model = keras.Sequential(
        [
            layers.Input(shape=(2,)),
            layers.Dense(16, activation="relu"),
            layers.Dense(8, activation="relu"),
            layers.Dense(1, activation="sigmoid"),
        ]
    )
    model.compile(optimizer="adam", loss="binary_crossentropy", metrics=[keras.metrics.AUC(name="auc")])
    model.fit(X_train, y_train, epochs=6, batch_size=256, verbose=0)
    _, auc = model.evaluate(X_test, y_test, verbose=0)
    output_dir.mkdir(parents=True, exist_ok=True)
    model.save(output_dir / "purchase_propensity_tensorflow.keras")
    return float(auc)


def main() -> None:
    parser = argparse.ArgumentParser(description="Train recommendation behavior models")
    parser.add_argument("--input", default="data/processed/user_interactions.csv")
    parser.add_argument("--output-dir", default="data/models")
    args = parser.parse_args()

    df = load_data(Path(args.input))
    out = Path(args.output_dir)
    sklearn_auc = train_sklearn(df, out)
    tf_auc = train_tensorflow(df, out)
    print(f"scikit-learn AUC: {sklearn_auc:.4f}")
    print(f"tensorflow AUC: {tf_auc:.4f}")


if __name__ == "__main__":
    main()
