"""Solución de la práctica 1: resumen de ventas por canal."""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_1 import ejecutar  # noqa: E402


def transformar(df):
    return (
        df.groupBy("canal")
        .agg(F.count("*").alias("lineas"), F.sum("importe").alias("total"))
        .orderBy("canal")
    )


if __name__ == "__main__":
    ejecutar(transformar)
