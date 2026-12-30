"""Solución de la práctica 2: detectar una clave dominante y repartirla."""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def transformar(df):
    maxima = df.groupBy("cliente_id").agg(F.count("*").alias("filas")).orderBy(F.desc("filas")).first()
    proporcion = maxima["filas"] / df.count()
    return proporcion, df.repartition(4, "cliente_id")


if __name__ == "__main__":
    ejecutar(transformar)
