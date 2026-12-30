"""Solución de la práctica 2: dos grupos claramente separados."""

import sys
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.feature import StandardScaler, VectorAssembler

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def agrupar(df):
    pipeline = Pipeline(
        stages=[
            VectorAssembler(inputCols=["x", "y"], outputCol="features"),
            StandardScaler(
                inputCol="features", outputCol="features_escaladas", withMean=True, withStd=True
            ),
            KMeans(k=2, seed=42, featuresCol="features_escaladas"),
        ]
    )
    return pipeline.fit(df).transform(df)


if __name__ == "__main__":
    ejecutar(agrupar)
