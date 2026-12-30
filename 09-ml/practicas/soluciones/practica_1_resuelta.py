"""Solución de la práctica 1: un pipeline de clasificación."""

import sys
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def entrenar(df):
    pipeline = Pipeline(
        stages=[
            VectorAssembler(inputCols=["x1", "x2"], outputCol="features"),
            LogisticRegression(
                featuresCol="features", labelCol="label", maxIter=30, regParam=0.1
            ),
        ]
    )
    return pipeline.fit(df).transform(df)


if __name__ == "__main__":
    ejecutar(entrenar)
