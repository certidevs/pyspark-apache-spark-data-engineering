"""Solución de la práctica 2: pedidos distintos y total por categoría."""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def transformar(df):
    return (
        df.groupBy("categoria")
        .agg(
            F.countDistinct("pedido_id").alias("pedidos"),
            F.sum("importe").alias("total"),
        )
        .orderBy("categoria")
    )


if __name__ == "__main__":
    ejecutar(transformar)
