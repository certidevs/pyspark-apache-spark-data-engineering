"""Solución de la práctica 2: importe de las líneas válidas."""

import sys
from pathlib import Path

from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from practica_2 import ejecutar  # noqa: E402


def transformar(df):
    return (
        df.withColumn(
            "importe",
            F.round(F.col("unidades") * F.col("precio") * (1 - F.col("descuento")), 2),
        )
        .filter(F.col("importe") > 0)
        .select("pedido_id", "importe")
        .orderBy("pedido_id")
    )


if __name__ == "__main__":
    ejecutar(transformar)
